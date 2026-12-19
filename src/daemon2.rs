#[cfg(unix)]
pub fn run(project: &std::path::Path) -> Result<(), crate::Error> {
    use crate::resident::{InstanceManager, RuntimeGuard};
    use std::{
        fs,
        io::ErrorKind,
        os::unix::net::UnixListener,
        sync::{
            atomic::{AtomicBool, Ordering},
            Arc,
        },
        time::Duration,
    };

    let guard = RuntimeGuard::acquire(project)?;
    let pid = guard.dir.join("daemon.pid");
    fs::write(&pid, std::process::id().to_string())?;
    let listener = UnixListener::bind(&guard.socket)?;
    listener.set_nonblocking(true)?;
    let manager = Arc::new(InstanceManager::new(project));
    let workflows = Arc::new(WorkflowManager::new(project)?);
    let running = Arc::new(AtomicBool::new(true));
    let mut handlers = Vec::new();
    while running.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((stream, _)) => {
                let manager = Arc::clone(&manager);
                let running = Arc::clone(&running);
                let workflows = Arc::clone(&workflows);
                handlers.push(std::thread::spawn(move || {
                    handle(stream, manager, workflows, running)
                }));
            }
            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                std::thread::sleep(Duration::from_millis(5));
            }
            Err(error) => return Err(error.into()),
        }
    }
    for handler in handlers {
        let _ = handler.join();
    }
    manager.stop_all();
    workflows.stop_all();
    let _ = fs::remove_file(pid);
    Ok(())
}

#[cfg(unix)]
fn handle(
    mut stream: std::os::unix::net::UnixStream,
    manager: std::sync::Arc<crate::resident::InstanceManager>,
    workflows: std::sync::Arc<WorkflowManager>,
    running: std::sync::Arc<std::sync::atomic::AtomicBool>,
) {
    use crate::resident::{read_frame, write_frame, Command, Request, Response, PROTOCOL_VERSION};
    use std::sync::atomic::Ordering;
    let request: Request = match read_frame(&mut stream) {
        Ok(request) => request,
        Err(_) => return,
    };
    let id = request.request_id.clone();
    let result = match request.command {
        Command::Ping => Ok(serde_json::json!({"pong": true, "pid": std::process::id()})),
        Command::List => Ok(manager.list()),
        Command::Inspect { instance } => Ok(manager.inspect(&instance)),
        Command::Stop { instance } => {
            Ok(serde_json::json!({"stopped": manager.stop(&instance)}))
        }
        Command::Gc => Ok(serde_json::json!({"removed": manager.gc()})),
        Command::StopAll => {
            let count = manager.stop_all();
            running.store(false, Ordering::SeqCst);
            Ok(serde_json::json!({"stopped": count}))
        }
        Command::Invoke { instance, inputs } => {
            manager.invoke(&instance, inputs, id.clone(), request.run_id)
        }
        Command::WorkflowStart { spec, max_iterations } => workflows.start(spec, max_iterations),
        Command::WorkflowList => Ok(workflows.list()),
        Command::WorkflowInspect { workflow_id } => workflows.inspect(&workflow_id),
        Command::WorkflowPause { workflow_id } => workflows.pause(&workflow_id),
        Command::WorkflowResume { workflow_id, allow_duplicates } => workflows.resume(&workflow_id, allow_duplicates),
        Command::WorkflowStop { workflow_id } => workflows.stop(&workflow_id),
        Command::WorkflowEvents { workflow_id } => workflows.events(&workflow_id),
        Command::WorkflowGc => workflows.gc(),
    };
    let (ok, payload) = match result {
        Ok(value) => (true, value),
        Err(error) => (false, serde_json::json!({"error": error.to_string()})),
    };
    let _ = write_frame(
        &mut stream,
        &Response {
            version: PROTOCOL_VERSION,
            request_id: id,
            ok,
            payload,
        },
    );
}

#[cfg(unix)]
struct WorkflowManager { project: std::path::PathBuf, active: std::sync::Mutex<std::collections::BTreeMap<String, (crate::workflow::Scheduler, std::sync::Arc<crate::workflow_store::WorkflowStore>)>> }

#[cfg(unix)]
impl WorkflowManager {
    fn new(project:&std::path::Path)->Result<Self,crate::Error>{
        let manager=Self{project:project.into(),active:std::sync::Mutex::new(std::collections::BTreeMap::new())};
        manager.recover_startup()?;
        Ok(manager)
    }
    fn recover_startup(&self)->Result<(),crate::Error>{
        let reg=crate::Registry::load(&self.project)?;
        for id in crate::workflow_store::WorkflowStore::list(&self.project)? {
            let store=match crate::workflow_store::WorkflowStore::open(&self.project,&id){Ok(s)=>std::sync::Arc::new(s),Err(_)=>continue};
            let mut state=store.rebuild()?;
            if matches!(state.state.as_str(),"running"|"pausing"|"stopping"){store.set_state("interrupted")?;state=store.rebuild()?;}
            let spec=store.spec()?;
            for resident in state.resident_refs.values().cloned().collect::<Vec<_>>() {
                if !state.state_lost.contains(&resident) { store.mark_state_lost(&resident)?; }
            }
            state=store.rebuild()?;
            let caps=capabilities(&state,&spec,&reg);
            let mut restore=std::collections::BTreeMap::new();
            for resident in &state.state_lost { restore.insert(resident.clone(),false); }
            let mut decision=store.recovery_decision(&caps,&restore)?;
            if spec.policy.recovery==crate::workflow::RecoveryPolicy::Manual&&decision==crate::workflow_store::RecoveryDecision::AutoReplay{decision=crate::workflow_store::RecoveryDecision::ManualRequired;}
            match decision {
                crate::workflow_store::RecoveryDecision::AutoReplay => {
                    let replay=replay_tokens(&store,&state)?;
                    let exec=std::sync::Arc::new(crate::workflow::ProductionNodeExecutor::new(crate::Registry::load(&self.project)?,&self.project));
                    let scheduler=crate::workflow::Scheduler::replay_with_store(spec,exec,store.clone(),replay)?;
                    store.set_state("running")?;
                    watch(scheduler.clone(),store.clone());
                    self.active.lock().unwrap().insert(id,(scheduler,store));
                }
                crate::workflow_store::RecoveryDecision::Stop if state.state=="interrupted" => { store.set_state("completed")?; }
                _ => {}
            }
        }
        Ok(())
    }
    fn start(&self,mut spec:crate::workflow::WorkflowSpec,max_iterations:Option<u64>)->Result<serde_json::Value,crate::Error>{if let Some(n)=max_iterations{spec.policy.max_iterations=Some(n);spec.refresh_hash()?}spec.verify_integrity()?;let id=format!("{}-{}",&spec.spec_hash[..spec.spec_hash.len().min(12)],crate::workflow_store::WorkflowStore::list(&self.project)?.len());let store=std::sync::Arc::new(crate::workflow_store::WorkflowStore::create(&self.project,&id,&spec.spec_hash,&spec)?);store.set_state("running")?;let reg=crate::Registry::load(&self.project)?;let exec=std::sync::Arc::new(crate::workflow::ProductionNodeExecutor::new(reg,&self.project));let scheduler=crate::workflow::Scheduler::start_with_store(spec,exec,store.clone())?;watch(scheduler.clone(),store.clone());self.active.lock().unwrap().insert(id.clone(),(scheduler,store));Ok(serde_json::json!({"workflow_id":id,"state":"running"}))}
    fn list(&self)->serde_json::Value{serde_json::json!(crate::workflow_store::WorkflowStore::list(&self.project).unwrap_or_default())}
    fn inspect(&self,id:&str)->Result<serde_json::Value,crate::Error>{let active=self.active.lock().unwrap();if let Some((scheduler,store))=active.get(id){let x=store.rebuild()?;let manual=manual_required(store,&x,&store.spec()?,&crate::Registry::load(&self.project)?)?;return Ok(serde_json::json!({"workflow_id":id,"state":x.state,"scheduler_state":scheduler.inspect().state,"manual_required":manual,"spec_hash":x.spec_hash,"pending":x.pending.len(),"leased":x.leased.len(),"acked":x.acked.len(),"barriers":x.barriers_ready,"state_lost":x.state_lost}));}drop(active);let s=crate::workflow_store::WorkflowStore::open(&self.project,id)?;let x=s.rebuild()?;let manual=manual_required(&s,&x,&s.spec()?,&crate::Registry::load(&self.project)?)?;Ok(serde_json::json!({"workflow_id":id,"state":x.state,"manual_required":manual,"spec_hash":x.spec_hash,"pending":x.pending.len(),"leased":x.leased.len(),"acked":x.acked.len(),"barriers":x.barriers_ready,"state_lost":x.state_lost}))}
    fn pause(&self,id:&str)->Result<serde_json::Value,crate::Error>{if let Some((s,st))=self.active.lock().unwrap().get(id){s.pause();st.set_state("paused")?;}else{crate::workflow_store::WorkflowStore::open(&self.project,id)?.set_state("paused")?;}Ok(serde_json::json!({"paused":true}))}
    fn resume(&self,id:&str,allow:bool)->Result<serde_json::Value,crate::Error>{if let Some((s,st))=self.active.lock().unwrap().get(id){let x=st.rebuild()?;if manual_required(st,&x,&st.spec()?,&crate::Registry::load(&self.project)?)?&&!allow{return Err(crate::Error::Policy("manual recovery requires confirmation".into()))}s.resume();st.set_state("running")?;return Ok(serde_json::json!({"resumed":true}));}let st=std::sync::Arc::new(crate::workflow_store::WorkflowStore::open(&self.project,id)?);let x=st.rebuild()?;let spec=st.spec()?;if manual_required(&st,&x,&spec,&crate::Registry::load(&self.project)?)?&&!allow{return Err(crate::Error::Policy("manual recovery requires confirmation".into()))}let replay=replay_tokens(&st,&x)?;let exec=std::sync::Arc::new(crate::workflow::ProductionNodeExecutor::new(crate::Registry::load(&self.project)?,&self.project));let scheduler=crate::workflow::Scheduler::replay_with_store(spec,exec,st.clone(),replay)?;st.set_state("running")?;watch(scheduler.clone(),st.clone());self.active.lock().unwrap().insert(id.into(),(scheduler,st));Ok(serde_json::json!({"resumed":true}))}
    fn stop(&self,id:&str)->Result<serde_json::Value,crate::Error>{if let Some((s,st))=self.active.lock().unwrap().get(id){s.stop();st.set_state("stopped")?;}else{crate::workflow_store::WorkflowStore::open(&self.project,id)?.set_state("stopped")?;}Ok(serde_json::json!({"stopped":true}))}
    fn events(&self,id:&str)->Result<serde_json::Value,crate::Error>{let active=self.active.lock().unwrap();let journal=if let Some((_,st))=active.get(id){st.journal()?}else{crate::workflow_store::WorkflowStore::open(&self.project,id)?.journal()?};Ok(serde_json::to_value(journal).map_err(|_|crate::Error::Internal("workflow events serialization failed".into()))?)}
    fn gc(&self)->Result<serde_json::Value,crate::Error>{let terminal={let active=self.active.lock().unwrap();active.iter().filter_map(|(id,(s,_))|matches!(s.inspect().state,crate::workflow::SchedulerState::Completed|crate::workflow::SchedulerState::Stopped|crate::workflow::SchedulerState::Failed).then(||id.clone())).collect::<Vec<_>>()};{let mut active=self.active.lock().unwrap();for id in terminal{active.remove(&id);}}let n=std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs();Ok(serde_json::json!({"removed":crate::workflow_store::WorkflowStore::gc(&self.project,n.saturating_sub(86400))?}))}
    fn stop_all(&self){for (_id,(s,st)) in self.active.lock().unwrap().iter(){if matches!(s.inspect().state,crate::workflow::SchedulerState::Completed|crate::workflow::SchedulerState::Stopped|crate::workflow::SchedulerState::Failed){continue}s.stop();let _=st.set_state("interrupted");if let Ok(state)=st.rebuild(){let _=st.checkpoint(&state);}}}
}

#[cfg(unix)]
fn capabilities(state:&crate::workflow_store::WorkflowStateRecord,spec:&crate::workflow::WorkflowSpec,reg:&crate::Registry)->std::collections::BTreeMap<String,crate::workflow_store::NodeCapability>{
    let mut caps=std::collections::BTreeMap::new();
    for token in state.pending.values().chain(state.leased.values()) {
        if let Some(node)=state.leased_nodes.get(&token.idempotency_key).copied().or(token.edge) {
            if let Some(node_ref)=spec.nodes.get(node) { if let Some(f)=reg.functions.get(node_ref.base()) {
                caps.insert(token.idempotency_key.clone(),crate::workflow_store::NodeCapability{idempotent:f.idempotent,resumable:f.resumable&&!node_ref.is_resident(),checkpoint_restore:false});
            }
            }
        }
    }
    caps
}

#[cfg(unix)]
fn replay_tokens(store:&crate::workflow_store::WorkflowStore,state:&crate::workflow_store::WorkflowStateRecord)->Result<Vec<(usize,crate::workflow::ValueEnvelope)>,crate::Error>{
    let mut replay=Vec::new();for t in state.pending.values().chain(state.leased.values()){if let Some(node)=state.leased_nodes.get(&t.idempotency_key).copied().or(t.edge){replay.push((node,crate::workflow::ValueEnvelope{value:store.load_payload(t.value_ref.as_deref())?,payload_class:if t.value_ref.as_deref().is_some_and(|reference|reference.starts_with("h:")){crate::workflow::PayloadClass::SecretHandle}else{crate::workflow::PayloadClass::Ordinary},workflow_id:t.workflow_id.clone(),run_id:t.run_id.clone(),sequence:t.sequence,iteration:t.iteration,idempotency_key:t.idempotency_key.clone()}));}}Ok(replay)
}

#[cfg(unix)]
fn manual_required(store:&crate::workflow_store::WorkflowStore,state:&crate::workflow_store::WorkflowStateRecord,spec:&crate::workflow::WorkflowSpec,reg:&crate::Registry)->Result<bool,crate::Error>{
    let caps=capabilities(state,spec,reg);
    let restore=state.state_lost.iter().map(|resident|(resident.clone(),false)).collect();
    let decision=store.recovery_decision(&caps,&restore)?;
    Ok(decision==crate::workflow_store::RecoveryDecision::ManualRequired||(decision==crate::workflow_store::RecoveryDecision::AutoReplay&&spec.policy.recovery==crate::workflow::RecoveryPolicy::Manual))
}

#[cfg(unix)]
fn watch(scheduler:crate::workflow::Scheduler,store:std::sync::Arc<crate::workflow_store::WorkflowStore>){
    std::thread::spawn(move||{
        let snap=scheduler.wait();
        let existing=store.rebuild().ok().map(|s|s.state).unwrap_or_default();
        let state=if matches!(existing.as_str(),"interrupted"|"stopped"){existing.as_str()}else{match snap.state{crate::workflow::SchedulerState::Completed=>"completed",crate::workflow::SchedulerState::Stopped=>"stopped",crate::workflow::SchedulerState::Paused=>"paused",crate::workflow::SchedulerState::Failed=>"failed",_=>"interrupted"}};
        let _=store.set_state(state);
        if let Ok(state)=store.rebuild(){let _=store.checkpoint(&state);}
    });
}
