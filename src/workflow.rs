//! Versioned workflow IR and static validation.
//!
//! This module deliberately stops at compilation.  Execution belongs to the
//! resident daemon and is kept separate so a malformed workflow can never
//! partially start workers.

use crate::{Error, Registry};
use crate::runner::BoundedCommandRunner;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::{BTreeMap, BTreeSet, VecDeque}, path::Path, sync::{mpsc, Arc, Condvar, Mutex}, thread, time::{Duration,Instant}};

pub const IR_VERSION: u32 = 2;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
pub enum NodeRef {
    EphemeralFunction { base: String, activation: u32 },
    ResidentInstance { base: String, id: u32 },
    CreateResident { base: String, id: u32 },
}

impl NodeRef {
    pub fn base(&self) -> &str { match self { Self::EphemeralFunction { base, .. } | Self::ResidentInstance { base, .. } | Self::CreateResident { base, .. } => base } }
    pub fn instance_key(&self) -> Option<String> { match self { Self::EphemeralFunction { .. } => None, Self::ResidentInstance { base, id } | Self::CreateResident { base, id } => Some(format!("{base}#{id}")) } }
    pub fn is_resident(&self) -> bool { !matches!(self, Self::EphemeralFunction { .. }) }
    pub fn is_creator(&self) -> bool { matches!(self, Self::CreateResident { .. }) }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct PortBlock { pub name: String, pub output: bool, pub pinned: bool }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RouteStep { Node(NodeRef), Block(PortBlock) }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Route {
    pub line: usize,
    pub steps: Vec<RouteStep>,
    /// Only seeded routes start on their own.  In the formal DSL this is
    /// spelled with `start`; routes without it merely attach downstream edges.
    #[serde(default = "route_is_seeded")]
    pub seeded: bool,
}

fn route_is_seeded() -> bool { true }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Edge { pub from: usize, pub to: usize, pub queue_capacity: usize }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct CreationBarrier { pub base: String, pub id: u32, pub creator_node: usize, pub waiters: Vec<usize> }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum RecoveryPolicy { Manual, AutoSafe }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum ErrorPolicy { Pause, Stop, Continue }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkflowPolicy { pub edge_queue_capacity: usize, pub scc_in_flight: usize, pub max_iterations: Option<u64>, pub deadline_secs: Option<u64>, #[serde(default)] pub recovery: RecoveryPolicy, #[serde(default)] pub on_error: ErrorPolicy }

impl Default for RecoveryPolicy { fn default()->Self{Self::Manual} }
impl Default for ErrorPolicy { fn default()->Self{Self::Pause} }
impl Default for WorkflowPolicy { fn default() -> Self { Self { edge_queue_capacity: 1, scc_in_flight: 1, max_iterations: None, deadline_secs: None, recovery:RecoveryPolicy::Manual, on_error:ErrorPolicy::Pause } } }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct WorkflowSpec {
    pub version: u32,
    pub routes: Vec<Route>,
    pub nodes: Vec<NodeRef>,
    pub edges: Vec<Edge>,
    pub barriers: Vec<CreationBarrier>,
    pub cycle_domains: Vec<Vec<usize>>,
    pub policy: WorkflowPolicy,
    pub spec_hash: String,
}

impl WorkflowSpec {
    pub(crate) fn calculate_hash(&self)->Result<String,Error>{let mut unsigned=self.clone();unsigned.spec_hash.clear();let bytes=serde_json::to_vec(&unsigned).map_err(|_|Error::Internal("workflow serialization failed".into()))?;Ok(format!("{:x}",Sha256::digest(bytes)))}
    pub fn refresh_hash(&mut self)->Result<(),Error>{self.spec_hash=self.calculate_hash()?;Ok(())}
    pub fn verify_integrity(&self)->Result<(),Error>{if self.version!=IR_VERSION{return Err(Error::Integrity(format!("unsupported workflow IR version: {}",self.version)))}if self.spec_hash!=self.calculate_hash()?{return Err(Error::Integrity("workflow spec hash mismatch".into()))}Ok(())}
    pub fn compile(text: &str, registry: &Registry) -> Result<Self, Error> {
        if text.lines().any(|l| l.trim_start().starts_with("workflow ")) {
            return Self::compile_formal(text, registry);
        }
        Self::compile_legacy(text, registry)
    }

    /// Compile the original line-oriented graph notation.  It remains an
    /// implementation compatibility format; user-facing documentation uses
    /// the block form handled by `compile_formal`.
    fn compile_legacy(text: &str, registry: &Registry) -> Result<Self, Error> {
        Self::compile_routes(text, registry, None)
    }

    fn compile_routes(text: &str, registry: &Registry, seeded_routes: Option<&[bool]>) -> Result<Self, Error> {
        let mut routes: Vec<Route> = Vec::new();
        let mut declared_creators = Vec::<(String,u32)>::new();
        let mut activation = BTreeMap::<String, u32>::new();
        for (line_no, raw) in text.lines().enumerate() {
            let line = raw.split_once("//").map(|(code,_)|code).unwrap_or(raw).trim();
            if line.is_empty() || line.starts_with("//") { continue; }
            let normalized = line.replace('→', "->");
            let pieces = normalized.split("->").map(str::trim).filter(|x| !x.is_empty()).collect::<Vec<_>>();
            if pieces.is_empty() { continue; }
            let mut steps = Vec::new();
            for (pos, piece) in pieces.iter().enumerate() {
                if piece.starts_with('[') {
                    let end = piece.rfind(']').ok_or_else(|| Error::Invalid(format!("workflow line {}: unclosed block", line_no + 1)))?;
                    if end != piece.len() - 1 { return Err(Error::Invalid(format!("workflow line {}: unexpected text after block", line_no + 1))); }
                    let name = piece[1..end].trim();
                    if name.is_empty() { return Err(Error::Invalid(format!("workflow line {}: empty block", line_no + 1))); }
                    let pinned = name.ends_with('#');
                    let name = name.trim_end_matches('#').to_string();
                    steps.push(RouteStep::Block(PortBlock { name, output: pos == pieces.len() - 1, pinned }));
                } else {
                    let node = parse_node(piece, &mut activation)?;
                    if !registry.functions.contains_key(node.base()) { return Err(Error::UnknownFunction(node.base().into())); }
                    if let NodeRef::CreateResident { base, id } = &node { declared_creators.push((base.clone(), *id)); }
                    steps.push(RouteStep::Node(node));
                }
            }
            if !steps.iter().any(|x| matches!(x, RouteStep::Node(_))) { return Err(Error::Invalid(format!("workflow line {}: route has no function", line_no + 1))); }
            let seeded = seeded_routes.and_then(|flags| flags.get(routes.len())).copied().unwrap_or(true);
            routes.push(Route { line: line_no + 1, steps, seeded });
        }
        if routes.is_empty() { return Err(Error::Invalid("workflow has no routes".into())); }
        if !routes.iter().any(|route| route.seeded) { return Err(Error::Invalid("workflow has no `start` route".into())); }
        let mut creator_keys = BTreeSet::new();
        for key in declared_creators {
            if !creator_keys.insert(key.clone()) { return Err(Error::Invalid(format!("duplicate creator for {}#{}", key.0, key.1))); }
        }
        let mut nodes = Vec::new();
        let mut index = BTreeMap::<NodeRef, usize>::new();
        let mut edges = Vec::new();
        for route in &routes {
            let route_nodes = route.steps.iter().filter_map(|s| if let RouteStep::Node(n) = s { Some(canonical_node(n, &creator_keys)) } else { None }).collect::<Vec<_>>();
            for n in &route_nodes {
                if !index.contains_key(n) {
                    let id = nodes.len();
                    index.insert(n.clone(), id);
                    nodes.push(n.clone());
                }
            }
            for pair in route_nodes.windows(2) { edges.push(Edge { from: index[&pair[0]], to: index[&pair[1]], queue_capacity: 1 }); }
        }
        let mut creators = BTreeMap::<(String,u32), usize>::new();
        for key in creator_keys {
            let node = NodeRef::CreateResident { base: key.0.clone(), id: key.1 };
            let i = index[&node];
            creators.insert(key, i);
        }
        let mut barriers = Vec::new();
        for ((base,id), creator_node) in &creators {
            let key = format!("{base}#{id}");
            let waiters = nodes.iter().enumerate().filter_map(|(i,n)| (n.instance_key().as_deref() == Some(&key) && !n.is_creator()).then_some(i)).collect();
            barriers.push(CreationBarrier { base: base.clone(), id: *id, creator_node: *creator_node, waiters });
        }
        let cycle_domains = sccs(nodes.len(), &edges).into_iter().filter(|c| c.len() > 1 || edges.iter().any(|e| e.from == c[0] && e.to == c[0])).collect::<Vec<_>>();
        let canonical_keys = creators.keys().cloned().collect::<BTreeSet<_>>();
        for domain in &cycle_domains {
            let has_seed = routes.iter().filter(|r| r.seeded).any(|r| r.steps.iter().filter_map(|s| if let RouteStep::Node(n)=s {Some(index[&canonical_node(n, &canonical_keys)])} else {None}).next().is_some_and(|node| {
                if !domain.contains(&node) || nodes[node].is_creator() { return false; }
                match nodes[node].instance_key() { Some(key) => !creators.keys().any(|(base,id)| key == format!("{base}#{id}")), None => true }
            }));
            if !has_seed { return Err(Error::Invalid(format!("cycle domain {:?} has no initial seed", domain))); }
        }
        let mut spec = Self { version: IR_VERSION, routes, nodes, edges, barriers, cycle_domains, policy: WorkflowPolicy::default(), spec_hash: String::new() };
        spec.spec_hash = spec.calculate_hash()?;
        Ok(spec)
    }

    fn compile_formal(text: &str, registry: &Registry) -> Result<Self, Error> {
        let mut body = false;
        let mut in_policy = false;
        let mut aliases = BTreeMap::<String, (String, bool, u32)>::new();
        let mut alias_ids = BTreeMap::<String, u32>::new();
        let mut routes: Vec<String> = Vec::new();
        let mut seeded_routes = Vec::new();
        let mut policy = WorkflowPolicy::default();
        let mut saw_workflow = false;
        for (line_no, raw) in text.lines().enumerate() {
            let line = raw.split_once("//").map(|(code,_)|code).unwrap_or(raw).trim();
            if line.is_empty() || line.starts_with("//") { continue; }
            if line.starts_with("workflow ") && line.ends_with('{') { saw_workflow = true; body = true; continue; }
            if !body { continue; }
            if line == "}" {
                if in_policy { in_policy = false; } else { body = false; }
                continue;
            }
            if line == "policy {" { in_policy = true; continue; }
            if let Some(rest) = line.strip_prefix("resident ") {
                let words = rest.split_whitespace().collect::<Vec<_>>();
                if words.len() != 4 || words[1] != "=" || !matches!(words[3], "eager" | "lazy") {
                    return Err(Error::Invalid(format!("workflow line {}: expected `resident alias = Function eager|lazy`", line_no + 1)));
                }
                let alias = words[0].to_string();
                if aliases.contains_key(&alias) { return Err(Error::Invalid(format!("duplicate resident alias: {alias}"))); }
                let base = words[2].to_string();
                if !registry.functions.contains_key(&base) { return Err(Error::UnknownFunction(base)); }
                let id = alias_ids.entry(base.clone()).or_insert(0);
                *id += 1;
                let id = *id;
                aliases.insert(alias, (base, words[3] == "lazy", id));
                continue;
            }
            if line.starts_with("queue ") || line.starts_with("cycle_in_flight ") || line.starts_with("recovery ") || line.starts_with("max_iterations ") || line.starts_with("timeout ") || line.starts_with("on_error ") {
                let mut p = line.split_whitespace().filter(|x| *x != "=");
                let key = p.next().unwrap();
                let value = p.next().unwrap_or("").trim_end_matches(',');
                match key {
                    "queue" => {policy.edge_queue_capacity = value.parse().map_err(|_| Error::Invalid(format!("workflow line {}: invalid queue", line_no + 1)))?;if policy.edge_queue_capacity==0{return Err(Error::Invalid(format!("workflow line {}: queue must be at least 1",line_no+1)))}}
                    "cycle_in_flight" => {policy.scc_in_flight=value.parse().map_err(|_|Error::Invalid(format!("workflow line {}: invalid cycle_in_flight",line_no+1)))?;if policy.scc_in_flight==0{return Err(Error::Invalid(format!("workflow line {}: cycle_in_flight must be at least 1",line_no+1)))}}
                    "max_iterations" => policy.max_iterations = Some(value.parse().map_err(|_| Error::Invalid(format!("workflow line {}: invalid max_iterations", line_no + 1)))?),
                    "timeout" => policy.deadline_secs = Some(value.trim_end_matches('s').parse().map_err(|_| Error::Invalid(format!("workflow line {}: invalid timeout", line_no + 1)))?),
                    "recovery" => policy.recovery=match value{"manual"=>RecoveryPolicy::Manual,"auto_safe"=>RecoveryPolicy::AutoSafe,_=>return Err(Error::Invalid(format!("workflow line {}: recovery must be manual or auto_safe",line_no+1)))},
                    "on_error" => policy.on_error=match value{"pause"=>ErrorPolicy::Pause,"stop"=>ErrorPolicy::Stop,"continue"=>ErrorPolicy::Continue,_=>return Err(Error::Invalid(format!("workflow line {}: on_error must be pause, stop, or continue",line_no+1)))},
                    _ => {}
                }
                continue;
            }
            if line.contains("->") || line.contains('→') {
                let normalized = line.replace('→', "->");
                let raw_parts = normalized.split("->").map(str::trim).filter(|x| !x.is_empty()).collect::<Vec<_>>();
                let seeded = raw_parts.first().copied() == Some("start");
                if raw_parts.iter().skip(1).any(|part| *part == "start") {
                    return Err(Error::Invalid(format!("workflow line {}: `start` is only valid at the beginning of a route", line_no + 1)));
                }
                let mut parts = Vec::new();
                for part in raw_parts {
                    if part == "start" { continue; }
                    if let Some((base, lazy, id)) = aliases.get(part).cloned() {
                        let marker = if lazy && !routes.iter().any(|r| r.split(" -> ").any(|n| n == format!("#{base}#{id}"))) { format!("#{base}#{id}") } else { format!("{base}#{id}") };
                        parts.push(marker);
                    } else {
                        if part.starts_with('#') { return Err(Error::Invalid(format!("workflow line {}: old creator syntax is not valid in formal blocks", line_no + 1))); }
                        if !registry.functions.contains_key(part) { return Err(Error::UnknownFunction(part.into())); }
                        parts.push(part.to_string());
                    }
                }
                if parts.len() < 1 { return Err(Error::Invalid(format!("workflow line {}: route has no node", line_no + 1))); }
                routes.push(parts.join(" -> "));
                seeded_routes.push(seeded);
                continue;
            }
            if line.ends_with('{') || line == "policy" { continue; }
            return Err(Error::Invalid(format!("workflow line {}: unrecognised statement", line_no + 1)));
        }
        if !saw_workflow || body { return Err(Error::Invalid("workflow block must be closed with `}`".into())); }
        if routes.is_empty() { return Err(Error::Invalid("workflow has no routes".into())); }
        let mut spec = Self::compile_routes(&routes.join("\n"), registry, Some(&seeded_routes))?;
        spec.policy = policy;
        for edge in &mut spec.edges { edge.queue_capacity = spec.policy.edge_queue_capacity.max(1); }
        spec.spec_hash = spec.calculate_hash()?;
        Ok(spec)
    }
    pub fn compile_file(path: &Path, registry: &Registry) -> Result<Self, Error> { Self::compile(&std::fs::read_to_string(path)?, registry) }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum PayloadClass{Ordinary,SecretHandle,VolatileSecret}
impl Default for PayloadClass{fn default()->Self{Self::Ordinary}}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct ValueEnvelope { pub value: serde_json::Value, #[serde(default)] pub payload_class:PayloadClass, pub workflow_id: String, pub run_id: String, pub sequence: u64, pub iteration: u64, pub idempotency_key: String }

pub trait NodeExecutor: Send + Sync + 'static {
    fn ensure_resident(&self, _node: &NodeRef) -> Result<(), String> { Ok(()) }
    fn execute(&self, node: &NodeRef, input: ValueEnvelope) -> Result<ValueEnvelope, String>;
}

/// Production adapter for the existing CLIX execution boundaries. Ephemeral
/// functions use the bounded child runner; resident functions stay behind the
/// already serialized resident-daemon queue.
pub struct ProductionNodeExecutor { pub registry: Arc<Registry>, pub project: std::path::PathBuf, pub timeout: Duration, pub output_limit: usize }

impl ProductionNodeExecutor {
    pub fn new(registry: Registry, project: impl Into<std::path::PathBuf>) -> Self { Self { registry: Arc::new(registry), project: project.into(), timeout: Duration::from_secs(30), output_limit: 1024 * 1024 } }
    fn inputs(&self, node: &NodeRef, envelope: &ValueEnvelope) -> Result<(crate::Function, BTreeMap<String,String>), String> {
        let f = self.registry.functions.get(node.base()).cloned().ok_or_else(|| format!("unknown function {}", node.base()))?;
        let mut values = match &envelope.value { serde_json::Value::Object(m) => m.iter().map(|(k,v)|(k.clone(),v.as_str().map(str::to_owned).unwrap_or_else(||v.to_string()))).collect(), serde_json::Value::String(s) => { let mut m=BTreeMap::new(); if let Some(k)=f.inputs.first(){m.insert(k.clone(),s.clone());} m }, serde_json::Value::Null => BTreeMap::new(), v => { let mut m=BTreeMap::new(); if let Some(k)=f.inputs.first(){m.insert(k.clone(),v.to_string());} m } };
        for (k,v) in &f.defaults { values.entry(k.clone()).or_insert(v.clone()); }
        for k in &f.inputs { if !values.contains_key(k) { return Err(format!("{} missing input {k}", node.base())); } }
        Ok((f,values))
    }
}

impl NodeExecutor for ProductionNodeExecutor {
    fn ensure_resident(&self, node: &NodeRef) -> Result<(), String> {
        if !node.is_resident() { return Ok(()); }
        let f = self.registry.functions.get(node.base()).ok_or_else(|| format!("unknown function {}", node.base()))?;
        if f.resident_adapter.as_deref() != Some("framed-v1") { return Err(format!("{} is not configured for framed-v1", node.base())); }
        #[cfg(unix)] { crate::resident::ensure_daemon(&self.project).map(|_| ()).map_err(|e| e.to_string()) }
        #[cfg(not(unix))] { Err("resident runtime requires Unix".into()) }
    }
    fn execute(&self, node: &NodeRef, envelope: ValueEnvelope) -> Result<ValueEnvelope, String> {
        let (f, values) = self.inputs(node, &envelope)?;
        if node.is_resident() {
            #[cfg(unix)] {
                self.ensure_resident(node)?;
                let inputs = serde_json::to_value(&values).map_err(|e| e.to_string())?;
                let instance = node.instance_key().ok_or_else(|| "resident instance missing key".to_string())?;
                let response = crate::resident::request(&self.project, crate::resident::Command::Invoke { instance, inputs }).map_err(|e| e.to_string())?;
                if !response.ok { return Err(response.payload.to_string()); }
                let value = response.payload.get("echo").cloned().unwrap_or(response.payload);
                return Ok(ValueEnvelope { value,payload_class:if f.durable_output{PayloadClass::Ordinary}else{PayloadClass::VolatileSecret}, ..envelope });
            }
            #[cfg(not(unix))] { return Err("resident runtime requires Unix".into()); }
        }
        let args = f.argv.iter().map(|a| a.strip_prefix('[').and_then(|x|x.strip_suffix(']')).and_then(|k|values.get(k)).cloned().unwrap_or_else(||a.clone())).collect::<Vec<_>>();
        let result = BoundedCommandRunner { timeout: self.timeout, limit: self.output_limit }.run(&f.program, &args).map_err(|e| e.to_string())?;
        if result.timed_out { return Err(format!("{} timed out", f.name)); }
        if result.stdout_meta.truncated || result.stderr_meta.truncated { return Err(format!("{} exceeded output limit", f.name)); }
        if result.exit_code != Some(0) { return Err(format!("{} exited with {:?}", f.name, result.exit_code)); }
        let text = String::from_utf8(result.stdout).map_err(|_| format!("{} output is not UTF-8", f.name))?;
        let value = if f.outputs.len() <= 1 { serde_json::json!({f.outputs.first().cloned().unwrap_or_else(|| "value".into()): text.trim_end()}) } else { serde_json::json!({"value": text.trim_end()}) };
        Ok(ValueEnvelope { value,payload_class:if f.durable_output{PayloadClass::Ordinary}else{PayloadClass::VolatileSecret}, ..envelope })
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum SchedulerState { Created, Running, Pausing, Paused, Stopping, Stopped, Completed, Failed }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchedulerEvent { pub kind: String, pub node: Option<usize>, pub iteration: u64, pub message: String }

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SchedulerSnapshot { pub workflow_id: String, pub run_id: String, pub state: SchedulerState, pub dispatched: u64, pub completed: u64, pub pending: usize, pub events: Vec<SchedulerEvent> }

enum Control { Pause, Resume, Stop }

struct PendingDispatch{node:usize,token:ValueEnvelope,edge:Option<usize>}

struct SchedulerInner { snapshot: Mutex<SchedulerSnapshot>, control: (Mutex<bool>, Condvar), tx: mpsc::Sender<Control>, join: Mutex<Option<thread::JoinHandle<()>>>, journal: Option<Arc<crate::workflow_store::WorkflowStore>> }

#[derive(Clone)]
pub struct Scheduler { inner: Arc<SchedulerInner> }

impl Scheduler {
    pub fn start(spec: WorkflowSpec, executor: Arc<dyn NodeExecutor>) -> Result<Self, Error> {
        Self::start_internal(spec, executor, None)
    }
    pub fn start_with_store(spec: WorkflowSpec, executor: Arc<dyn NodeExecutor>, store: Arc<crate::workflow_store::WorkflowStore>) -> Result<Self, Error> {
        Self::start_internal(spec, executor, Some(store))
    }
    pub fn replay_with_store(spec: WorkflowSpec, executor: Arc<dyn NodeExecutor>, store: Arc<crate::workflow_store::WorkflowStore>, replay: Vec<(usize, ValueEnvelope)>) -> Result<Self, Error> {
        Self::start_internal_replay(spec, executor, Some(store), Some(replay))
    }
    fn start_internal(spec: WorkflowSpec, executor: Arc<dyn NodeExecutor>, journal: Option<Arc<crate::workflow_store::WorkflowStore>>) -> Result<Self, Error> {
        Self::start_internal_replay(spec, executor, journal, None)
    }
    fn start_internal_replay(spec: WorkflowSpec, executor: Arc<dyn NodeExecutor>, journal: Option<Arc<crate::workflow_store::WorkflowStore>>, replay: Option<Vec<(usize, ValueEnvelope)>>) -> Result<Self, Error> {
        let workflow_id = spec.spec_hash.clone();
        let run_id = format!("run-{}", unix_millis());
        let (control_tx, control_rx) = mpsc::channel();
        let (result_tx, result_rx) = mpsc::channel::<(usize, ValueEnvelope, Result<ValueEnvelope, String>)>();
        let snapshot = SchedulerSnapshot { workflow_id: workflow_id.clone(), run_id: run_id.clone(), state: SchedulerState::Created, dispatched: 0, completed: 0, pending: 0, events: Vec::new() };
        let inner = Arc::new(SchedulerInner { snapshot: Mutex::new(snapshot), control: (Mutex::new(false), Condvar::new()), tx: control_tx, join: Mutex::new(None), journal });
        let thread_inner = inner.clone();
        let join = thread::spawn(move || run_scheduler(spec, executor, run_id, result_tx, result_rx, control_rx, thread_inner, replay));
        *inner.join.lock().unwrap() = Some(join);
        Ok(Self { inner })
    }
    pub fn wait(&self) -> SchedulerSnapshot {
        let state = loop {
            let state = self.inspect().state;
            if !matches!(state, SchedulerState::Created | SchedulerState::Running | SchedulerState::Pausing) { break state; }
            let guard = self.inner.control.0.lock().unwrap();
            let _ = self.inner.control.1.wait_timeout(guard, Duration::from_millis(25)).unwrap();
        };
        if matches!(state, SchedulerState::Created | SchedulerState::Running | SchedulerState::Pausing | SchedulerState::Stopping) {
            if let Some(j) = self.inner.join.lock().unwrap().take() { let _ = j.join(); }
        }
        self.inspect()
    }
    pub fn pause(&self) { let _ = self.inner.tx.send(Control::Pause); }
    pub fn resume(&self) { let _ = self.inner.tx.send(Control::Resume); }
    pub fn stop(&self) { let _ = self.inner.tx.send(Control::Stop); }
    pub fn inspect(&self) -> SchedulerSnapshot { self.inner.snapshot.lock().unwrap().clone() }
    }

fn run_scheduler(spec: WorkflowSpec, executor: Arc<dyn NodeExecutor>, run_id: String, result_tx: mpsc::Sender<(usize, ValueEnvelope, Result<ValueEnvelope, String>)>, result_rx: mpsc::Receiver<(usize, ValueEnvelope, Result<ValueEnvelope, String>)>, control_rx: mpsc::Receiver<Control>, inner: Arc<SchedulerInner>, replay: Option<Vec<(usize, ValueEnvelope)>>) {
    set_state(&inner, SchedulerState::Running);
    let started=Instant::now();
    let mut active = 0usize;
    let mut active_domains=vec![0usize;spec.cycle_domains.len()];
    let node_domains=(0..spec.nodes.len()).map(|node|spec.cycle_domains.iter().position(|domain|domain.contains(&node))).collect::<Vec<_>>();
    let mut sequence = 0u64;
    let mut deferred = VecDeque::<PendingDispatch>::new();
    if let Some(replay_tokens) = replay {
        for (idx, token) in replay_tokens { sequence = sequence.max(token.sequence); if !dispatch(idx, token.clone(), true, &spec, executor.clone(), result_tx.clone(), &mut active, &mut active_domains, &node_domains, &inner){defer(&mut deferred,PendingDispatch{node:idx,token,edge:None},&spec,&inner);} }
    } else {
        let mut pending_routes = BTreeSet::new();
        for route in spec.routes.iter().filter(|route| route.seeded) { if let Some(RouteStep::Node(node)) = route.steps.iter().find(|s| matches!(s, RouteStep::Node(_))) {
            let idx = spec_node_index(&spec.nodes, node).expect("compiled route node must exist");
            let blocked = matches!(node, NodeRef::ResidentInstance { base, id } if spec.barriers.iter().any(|b| b.base == *base && b.id == *id));
            if !blocked { pending_routes.insert(idx); }
        }}
        for idx in pending_routes { sequence += 1; let token = envelope(&spec.spec_hash, &run_id, sequence, 0, serde_json::Value::Null); if !dispatch(idx, token.clone(), false, &spec, executor.clone(), result_tx.clone(), &mut active, &mut active_domains, &node_domains, &inner){defer(&mut deferred,PendingDispatch{node:idx,token,edge:None},&spec,&inner);} }
    }
    loop {
        if spec.policy.deadline_secs.is_some_and(|seconds|started.elapsed()>=Duration::from_secs(seconds)){
            {let mut snapshot=inner.snapshot.lock().unwrap();snapshot.events.push(SchedulerEvent{kind:"deadline_exceeded".into(),node:None,iteration:0,message:"workflow deadline exceeded".into()});}
            set_state(&inner,SchedulerState::Failed);
            return;
        }
        while let Ok(c) = control_rx.try_recv() { match c { Control::Pause => { set_state(&inner, SchedulerState::Pausing); *inner.control.0.lock().unwrap() = true; set_state(&inner, SchedulerState::Paused); }, Control::Resume => { *inner.control.0.lock().unwrap() = false; inner.control.1.notify_all(); set_state(&inner, SchedulerState::Running); drain_deferred(&mut deferred,&spec,executor.clone(),result_tx.clone(),&mut active,&mut active_domains,&node_domains,&inner); }, Control::Stop => { set_state(&inner, SchedulerState::Stopping); set_state(&inner, SchedulerState::Stopped); return; } } }
        if active == 0 {
            if inner.snapshot.lock().unwrap().state == SchedulerState::Paused {
                match control_rx.recv() { Ok(Control::Resume) => { *inner.control.0.lock().unwrap() = false; inner.control.1.notify_all(); set_state(&inner, SchedulerState::Running); drain_deferred(&mut deferred,&spec,executor.clone(),result_tx.clone(),&mut active,&mut active_domains,&node_domains,&inner); continue; }, Ok(Control::Stop) | Err(_) => { set_state(&inner, SchedulerState::Stopped); return; }, Ok(Control::Pause) => continue }
            }
            drain_deferred(&mut deferred,&spec,executor.clone(),result_tx.clone(),&mut active,&mut active_domains,&node_domains,&inner);
            if active > 0 { continue; }
            if !deferred.is_empty(){set_state(&inner,SchedulerState::Failed);return;}
            set_state(&inner, SchedulerState::Completed); return;
        }
        let received = result_rx.recv_timeout(Duration::from_millis(25));
        let Ok((node, original, result)) = received else { continue };
        active = active.saturating_sub(1);
        if let Some(domain)=node_domains[node]{active_domains[domain]=active_domains[domain].saturating_sub(1);}
        match result {
            Ok(out) => {
                let iteration = out.iteration;
                let mut outgoing = Vec::new();
                let mut persistence_failed=false;
                if !spec.policy.max_iterations.is_some_and(|m| iteration >= m) {
                    for (edge_index,edge) in spec.edges.iter().enumerate().filter(|(_,edge)| edge.from == node) {
                        sequence += 1;
                        let mut next = out.clone();
                        next.sequence = sequence;
                        next.iteration += 1;
                        next.idempotency_key = format!("{}:{}", next.run_id, next.sequence);
                        let token=match persisted_token(&inner,&next,Some(edge.to)){Ok(token)=>token,Err(message)=>{pause_internal(&inner,&message);persistence_failed=true;break}};
                        journal(&inner, crate::workflow_store::JournalEvent::TokenEnqueued { token });
                        outgoing.push((edge.to, next,edge_index));
                    }
                }
                if persistence_failed{defer(&mut deferred,PendingDispatch{node,token:original,edge:None},&spec,&inner);continue}
                journal(&inner, crate::workflow_store::JournalEvent::NodeCompleted { node, idempotency_key: out.idempotency_key.clone() });
                if spec.nodes[node].is_resident() {
                    journal(&inner, crate::workflow_store::JournalEvent::BarrierReady { barrier: spec.nodes[node].instance_key().unwrap_or_default(), resident_ref: spec.nodes[node].instance_key() });
                }
                journal(&inner, crate::workflow_store::JournalEvent::TokenAcked { idempotency_key: out.idempotency_key.clone() });
                let paused = *inner.control.0.lock().unwrap();
                for (to, next,edge) in outgoing { if paused||!dispatch(to,next.clone(),true,&spec,executor.clone(),result_tx.clone(),&mut active,&mut active_domains,&node_domains,&inner){defer(&mut deferred,PendingDispatch{node:to,token:next,edge:Some(edge)},&spec,&inner);} }
                if !paused{drain_deferred(&mut deferred,&spec,executor.clone(),result_tx.clone(),&mut active,&mut active_domains,&node_domains,&inner);}
                { let mut s=inner.snapshot.lock().unwrap(); s.completed += 1; s.pending = active + deferred.len(); s.events.push(SchedulerEvent{kind:"node_completed".into(),node:Some(node),iteration,message:String::new()}); }
            }
            Err(message) => {
                journal(&inner, crate::workflow_store::JournalEvent::NodeFailed { node, idempotency_key: original.idempotency_key.clone(), error_code: "node_failed".into() });
                match spec.policy.on_error {
                    ErrorPolicy::Pause => { defer(&mut deferred,PendingDispatch{node,token:original,edge:None},&spec,&inner); let mut s=inner.snapshot.lock().unwrap(); s.events.push(SchedulerEvent{kind:"node_failed".into(),node:Some(node),iteration:0,message}); s.pending=active+deferred.len(); s.state=SchedulerState::Paused; *inner.control.0.lock().unwrap()=true; inner.control.1.notify_all(); }
                    ErrorPolicy::Stop => { journal(&inner,crate::workflow_store::JournalEvent::TokenAcked{idempotency_key:original.idempotency_key});let mut s=inner.snapshot.lock().unwrap();s.events.push(SchedulerEvent{kind:"node_failed".into(),node:Some(node),iteration:0,message});s.state=SchedulerState::Failed;inner.control.1.notify_all();return; }
                    ErrorPolicy::Continue => { journal(&inner,crate::workflow_store::JournalEvent::TokenAcked{idempotency_key:original.idempotency_key});let mut s=inner.snapshot.lock().unwrap();s.events.push(SchedulerEvent{kind:"node_failed".into(),node:Some(node),iteration:0,message});s.pending=active; }
                }
            }
        }
    }
}

fn dispatch(idx:usize, input:ValueEnvelope, already_enqueued:bool, spec:&WorkflowSpec, executor:Arc<dyn NodeExecutor>, result_tx:mpsc::Sender<(usize,ValueEnvelope,Result<ValueEnvelope,String>)>, active:&mut usize, active_domains:&mut[usize], node_domains:&[Option<usize>], inner:&Arc<SchedulerInner>)->bool {
    if *inner.control.0.lock().unwrap() { return false; }
    let token=match persisted_token(inner,&input,Some(idx)){Ok(token)=>token,Err(message)=>{pause_internal(inner,&message);return false}};
    if !already_enqueued { journal(inner, crate::workflow_store::JournalEvent::TokenEnqueued { token: token.clone() }); }
    if let Some(domain)=node_domains[idx]{if active_domains[domain]>=spec.policy.scc_in_flight.max(1){return false}active_domains[domain]+=1;}
    journal(inner, crate::workflow_store::JournalEvent::TokenLeased { token, node: idx });
    journal(inner, crate::workflow_store::JournalEvent::NodeStarted { node: idx, idempotency_key: input.idempotency_key.clone() });
    *active += 1; { let mut s=inner.snapshot.lock().unwrap(); s.dispatched += 1; s.pending=*active; }
    let node=spec.nodes[idx].clone(); let inner=inner.clone(); thread::spawn(move || { let original=input.clone(); let result = if node.is_creator() { executor.ensure_resident(&node).and_then(|_| executor.execute(&node,input)) } else { let _guard = node.instance_key().map(|k| resident_lock(&inner,&k)); executor.execute(&node,input) }; let _=result_tx.send((idx,original,result)); });
    true
}

fn drain_deferred(queue:&mut VecDeque<PendingDispatch>,spec:&WorkflowSpec,executor:Arc<dyn NodeExecutor>,result_tx:mpsc::Sender<(usize,ValueEnvelope,Result<ValueEnvelope,String>)>,active:&mut usize,active_domains:&mut[usize],node_domains:&[Option<usize>],inner:&Arc<SchedulerInner>){let count=queue.len();for _ in 0..count{let Some(pending)=queue.pop_front()else{break};if !dispatch(pending.node,pending.token.clone(),true,spec,executor.clone(),result_tx.clone(),active,active_domains,node_domains,inner){queue.push_back(pending);}}}

fn defer(queue:&mut VecDeque<PendingDispatch>,pending:PendingDispatch,spec:&WorkflowSpec,inner:&Arc<SchedulerInner>){let saturated=pending.edge.is_some_and(|edge|queue.iter().filter(|item|item.edge==Some(edge)).count()>=spec.edges[edge].queue_capacity.max(1));queue.push_back(pending);if saturated{*inner.control.0.lock().unwrap()=true;{let mut snapshot=inner.snapshot.lock().unwrap();snapshot.events.push(SchedulerEvent{kind:"queue_saturated".into(),node:None,iteration:0,message:"edge queue capacity reached; workflow paused".into()});snapshot.pending=queue.len();}set_state(inner,SchedulerState::Paused);}}

fn persisted_token(inner:&Arc<SchedulerInner>,envelope:&ValueEnvelope,node:Option<usize>)->Result<crate::workflow_store::PersistedToken,String>{let value_ref=match &inner.journal{Some(_)if envelope.payload_class==PayloadClass::VolatileSecret=>return Err("volatile output cannot cross a durable workflow boundary; declare --durable-output for verified non-secret data or pass a Vault handle".into()),Some(store)=>{let reference=store.persist_payload(&envelope.value).map_err(|error|error.to_string())?;reference.map(|id|if envelope.payload_class==PayloadClass::SecretHandle{format!("h:{id}")}else{id})},None=>None};Ok(crate::workflow_store::PersistedToken::from_envelope(envelope,node,value_ref))}

fn pause_internal(inner:&Arc<SchedulerInner>,message:&str){*inner.control.0.lock().unwrap()=true;{let mut snapshot=inner.snapshot.lock().unwrap();snapshot.state=SchedulerState::Paused;snapshot.events.push(SchedulerEvent{kind:"persistence_failed".into(),node:None,iteration:0,message:message.into()});}inner.control.1.notify_all();if let Some(store)=&inner.journal{if let Some(project)=store.dir.parent().and_then(|p|p.parent()).and_then(|p|p.parent()){if let Ok(events)=crate::events::EventStore::open(project,1000){let record=crate::events::new_record(crate::events::ErrorCode::Internal,"workflow payload persistence failed; workflow paused");let _=events.push(record,&crate::events::Redactor::new([]));}}}}

fn journal(inner: &Arc<SchedulerInner>, event: crate::workflow_store::JournalEvent) {
    if let Some(store) = &inner.journal {
        if store.append(event).is_err() {
            let mut s = inner.snapshot.lock().unwrap();
            s.state = SchedulerState::Paused;
            *inner.control.0.lock().unwrap() = true;
            inner.control.1.notify_all();
            drop(s);
            if let Some(project) = store.dir.parent().and_then(|p| p.parent()).and_then(|p| p.parent()) {
                if let Ok(events) = crate::events::EventStore::open(project, 1000) {
                    let mut record = crate::events::new_record(crate::events::ErrorCode::Internal, "workflow journal append failed; workflow paused");
                    record.run_id = inner.snapshot.lock().unwrap().run_id.clone();
                    let _ = events.push(record, &crate::events::Redactor::new([]));
                }
            }
        }
    }
}

fn resident_lock(_inner:&Arc<SchedulerInner>, _key:&str) -> () { () }
fn envelope(workflow_id:&str, run_id:&str, sequence:u64, iteration:u64, value:serde_json::Value)->ValueEnvelope { ValueEnvelope { value,payload_class:PayloadClass::Ordinary, workflow_id: workflow_id.into(), run_id: run_id.into(), sequence, iteration, idempotency_key: format!("{run_id}:{sequence}") } }
fn set_state(inner:&Arc<SchedulerInner>, state:SchedulerState) {
    { inner.snapshot.lock().unwrap().state=state; }
    let name = match state { SchedulerState::Created=>"created", SchedulerState::Running=>"running", SchedulerState::Pausing=>"pausing", SchedulerState::Paused=>"paused", SchedulerState::Stopping=>"stopping", SchedulerState::Stopped=>"stopped", SchedulerState::Completed=>"completed", SchedulerState::Failed=>"failed" };
    journal(inner, crate::workflow_store::JournalEvent::StateChanged { state: name.into() });
    inner.control.1.notify_all();
}
fn unix_millis()->u128 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_millis() }

fn parse_node(s: &str, activation: &mut BTreeMap<String,u32>) -> Result<NodeRef, Error> {
    let create = s.starts_with('#'); let body = s.trim_start_matches('#');
    if !body.contains('#') {
        if create || body.is_empty() { return Err(Error::Invalid(format!("invalid workflow node: {s}"))); }
        let n = activation.entry(body.into()).or_insert(0); let activation_id = *n; *n += 1;
        return Ok(NodeRef::EphemeralFunction { base: body.into(), activation: activation_id });
    }
    let (base, suffix) = body.rsplit_once('#').unwrap();
    if base.is_empty() || suffix.is_empty() || !suffix.bytes().all(|b| b.is_ascii_digit()) { return Err(Error::Invalid(format!("invalid workflow node: {s}"))); }
    let id = suffix.parse::<u32>().map_err(|_| Error::Invalid(format!("invalid workflow instance number: {s}")))?;
    if create { Ok(NodeRef::CreateResident { base: base.into(), id }) } else { Ok(NodeRef::ResidentInstance { base: base.into(), id }) }
}

fn canonical_node(node: &NodeRef, creators: &BTreeSet<(String, u32)>) -> NodeRef {
    match node {
        NodeRef::ResidentInstance { base, id } if creators.contains(&(base.clone(), *id)) =>
            NodeRef::CreateResident { base: base.clone(), id: *id },
        _ => node.clone(),
    }
}

fn spec_node_index(nodes: &[NodeRef], node: &NodeRef) -> Option<usize> {
    nodes.iter().position(|candidate| {
        candidate == node || (candidate.instance_key().is_some() && candidate.instance_key() == node.instance_key())
    })
}

fn sccs(n: usize, edges: &[Edge]) -> Vec<Vec<usize>> {
    fn visit(v:usize, edges:&[Edge], next:&mut usize, stack:&mut Vec<usize>, on:&mut BTreeSet<usize>, idx:&mut Vec<Option<usize>>, low:&mut Vec<usize>, out:&mut Vec<Vec<usize>>) { idx[v]=Some(*next);low[v]=*next;*next+=1;stack.push(v);on.insert(v);for w in edges.iter().filter(|e|e.from==v).map(|e|e.to){if idx[w].is_none(){visit(w,edges,next,stack,on,idx,low,out);low[v]=low[v].min(low[w]);}else if on.contains(&w){low[v]=low[v].min(idx[w].unwrap());}}if low[v]==idx[v].unwrap(){let mut c=Vec::new();loop{let w=stack.pop().unwrap();on.remove(&w);c.push(w);if w==v{break}}out.push(c);}}
    let mut out=Vec::new();let mut next=0;let mut st=Vec::new();let mut on=BTreeSet::new();let mut idx=vec![None;n];let mut low=vec![0;n];for v in 0..n{if idx[v].is_none(){visit(v,edges,&mut next,&mut st,&mut on,&mut idx,&mut low,&mut out);}}out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};
    fn reg() -> Registry { let root=std::env::temp_dir().join(format!("clix-wf-{}",std::process::id())); let _=std::fs::remove_dir_all(&root); let mut r=Registry::load(&root).unwrap(); for n in ["A","B","C"] { r.functions.insert(n.into(), crate::Function{name:n.into(),inputs:vec![],defaults:BTreeMap::new(),outputs:vec!["value".into()],kind:"test".into(),comment:String::new(),program:"true".into(),argv:vec![],resident_adapter:Some("framed-v1".into()),resident_ttl_secs:60,idempotent:false,resumable:false,durable_output:false}); } r }
    struct Deterministic { starts: Mutex<Vec<String>>, calls: AtomicUsize, fail: Option<String> }
    impl NodeExecutor for Deterministic { fn execute(&self, node:&NodeRef, mut input:ValueEnvelope)->Result<ValueEnvelope,String>{ self.starts.lock().unwrap().push(node.base().into()); self.calls.fetch_add(1,Ordering::SeqCst); if self.fail.as_deref()==Some(node.base()){return Err(format!("{} failed",node.base()))} input.value=serde_json::json!({"node":node.base(),"sequence":input.sequence}); Ok(input) } }
    struct Concurrent { active:AtomicUsize, max:AtomicUsize }
    impl NodeExecutor for Concurrent{fn execute(&self,_:&NodeRef,input:ValueEnvelope)->Result<ValueEnvelope,String>{let now=self.active.fetch_add(1,Ordering::SeqCst)+1;self.max.fetch_max(now,Ordering::SeqCst);std::thread::sleep(Duration::from_millis(20));self.active.fetch_sub(1,Ordering::SeqCst);Ok(input)}}
    struct Volatile;
    impl NodeExecutor for Volatile{fn execute(&self,_:&NodeRef,mut input:ValueEnvelope)->Result<ValueEnvelope,String>{input.value=serde_json::json!({"secret":"TOPSECRET"});input.payload_class=PayloadClass::VolatileSecret;Ok(input)}}
    #[test] fn multiline_parser_merges_residents_not_ephemeral() { let s=WorkflowSpec::compile("A#1 -> B -> #C#1\nC#1 -> A#1\nC -> B", &reg()).unwrap(); assert_eq!(s.nodes.iter().filter(|n|n.base()=="B").count(),2); assert!(s.nodes.iter().any(|n|matches!(n,NodeRef::CreateResident{base,..} if base=="C"))); assert_eq!(s.routes.len(),3); }
    #[test] fn duplicate_creator_and_bad_number_rejected() { assert!(WorkflowSpec::compile("#C#1 -> B\n#C#1 -> A",&reg()).is_err()); assert!(WorkflowSpec::compile("A#x -> B",&reg()).is_err()); }
    #[test] fn unseeded_cycle_rejected() { assert!(WorkflowSpec::compile("#A#1 -> B\nA#1 -> #A#1",&reg()).is_err()); }
    #[test] fn arrows_and_blocks_are_preserved() { let s=WorkflowSpec::compile("[input] -> A -> [value#]",&reg()).unwrap(); assert!(matches!(s.routes[0].steps[0],RouteStep::Block(_))); assert!(matches!(s.routes[0].steps[2],RouteStep::Block(PortBlock{pinned:true,..}))); }
    #[test] fn full_user_example_compiles_as_one_graph() { let s=WorkflowSpec::compile("A#1 -> B -> #C#1\nC#1 -> A#1\nC#1 -> A\nC -> B", &reg()).unwrap(); assert_eq!(s.routes.len(), 4); assert_eq!(s.barriers.len(), 1); assert!(!s.cycle_domains.is_empty()); assert!(!s.spec_hash.is_empty()); }
    #[test] fn independent_roots_start_in_parallel() { let s=WorkflowSpec::compile("A -> B\nC -> B",&reg()).unwrap(); let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None}); let h=Scheduler::start(s,e.clone()).unwrap(); let snap=h.wait(); assert_eq!(snap.state,SchedulerState::Completed); assert!(e.starts.lock().unwrap().iter().filter(|x|x.as_str()=="A"||x.as_str()=="C").count()==2); }
    #[test] fn cycle_repeats_with_bounded_single_token() { let mut s=WorkflowSpec::compile("A#1 -> B\nB -> A#1",&reg()).unwrap(); s.policy.max_iterations=Some(3); let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None}); let h=Scheduler::start(s,e.clone()).unwrap(); let snap=h.wait(); assert_eq!(snap.state,SchedulerState::Completed); assert!(snap.completed<=6); }
    #[test]fn scc_in_flight_limit_is_enforced(){let mut s=WorkflowSpec::compile("A#1 -> B#1\nB#1 -> A#1",&reg()).unwrap();s.policy.max_iterations=Some(2);s.policy.scc_in_flight=1;let e=Arc::new(Concurrent{active:AtomicUsize::new(0),max:AtomicUsize::new(0)});let snap=Scheduler::start(s,e.clone()).unwrap().wait();assert_eq!(snap.state,SchedulerState::Completed);assert_eq!(e.max.load(Ordering::SeqCst),1);}
    #[test]fn workflow_deadline_fails_closed(){let mut s=WorkflowSpec::compile("A",&reg()).unwrap();s.policy.deadline_secs=Some(0);let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None});let snap=Scheduler::start(s,e).unwrap().wait();assert_eq!(snap.state,SchedulerState::Failed);assert!(snap.events.iter().any(|event|event.kind=="deadline_exceeded"));}
    #[test]fn saturated_cycle_queue_pauses_instead_of_growing_unbounded(){let mut s=WorkflowSpec::compile("A#1 -> B#1\nA#1 -> B#1\nA#1 -> B#1\nB#1 -> A#1",&reg()).unwrap();s.policy.max_iterations=Some(2);s.policy.scc_in_flight=1;s.policy.edge_queue_capacity=1;for edge in &mut s.edges{edge.queue_capacity=1}let e=Arc::new(Concurrent{active:AtomicUsize::new(0),max:AtomicUsize::new(0)});let snap=Scheduler::start(s,e).unwrap().wait();assert_eq!(snap.state,SchedulerState::Paused);assert!(snap.events.iter().any(|event|event.kind=="queue_saturated"));}
    #[test] fn creator_barrier_releases_waiter() { let mut s=WorkflowSpec::compile("A -> #C#1\nC#1 -> B",&reg()).unwrap(); s.policy.max_iterations=Some(3); let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None}); let h=Scheduler::start(s,e.clone()).unwrap(); let snap=h.wait(); assert_eq!(snap.state,SchedulerState::Completed); let seen=e.starts.lock().unwrap(); assert!(seen.iter().any(|x|x=="C") && seen.iter().any(|x|x=="B")); }
    #[test] fn node_failure_is_recorded_without_panic() { let s=WorkflowSpec::compile("A -> B",&reg()).unwrap(); let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:Some("A".into())}); let h=Scheduler::start(s,e).unwrap(); let snap=h.wait(); assert!(snap.events.iter().any(|x|x.kind=="node_failed")); }
    #[test]fn error_policies_stop_or_continue_deterministically(){for(policy,expected)in[(ErrorPolicy::Stop,SchedulerState::Failed),(ErrorPolicy::Continue,SchedulerState::Completed)]{let mut s=WorkflowSpec::compile("A -> B",&reg()).unwrap();s.policy.on_error=policy;let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:Some("A".into())});let snap=Scheduler::start(s,e.clone()).unwrap().wait();assert_eq!(snap.state,expected);assert_eq!(e.starts.lock().unwrap().as_slice(),["A"]);}}
    #[test] fn creator_barrier_blocks_then_releases_waiters() { let mut s=WorkflowSpec::compile("A -> #C#1\nC#1 -> B\nC#1 -> A",&reg()).unwrap(); s.policy.max_iterations=Some(3); let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None}); let h=Scheduler::start(s,e.clone()).unwrap(); let snap=h.wait(); assert_eq!(snap.state,SchedulerState::Completed); assert!(e.starts.lock().unwrap().iter().any(|x|x=="B")); }
    #[test] fn fanout_branches_are_independent() { let s=WorkflowSpec::compile("A#1 -> B\nA#1 -> C",&reg()).unwrap(); let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None}); let h=Scheduler::start(s,e.clone()).unwrap(); let snap=h.wait(); assert_eq!(snap.state,SchedulerState::Completed); let seen=e.starts.lock().unwrap(); assert!(seen.iter().any(|x|x=="B") && seen.iter().any(|x|x=="C")); }
    #[test] fn node_failure_pauses_scc_but_independent_route_continues() { let s=WorkflowSpec::compile("A -> B\nC -> A",&reg()).unwrap(); let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:Some("B".into())}); let h=Scheduler::start(s,e.clone()).unwrap(); let snap=h.wait(); assert!(snap.events.iter().any(|x|x.kind=="node_failed")); assert!(e.starts.lock().unwrap().iter().any(|x|x=="C")); }
    #[test] fn full_user_example_executes_expected_parallel_cycle() { let mut s=WorkflowSpec::compile("A#1 -> B -> #C#1\nC#1 -> A#1\nC#1 -> A\nC -> B",&reg()).unwrap(); s.policy.max_iterations=Some(3); let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None}); let h=Scheduler::start(s,e.clone()).unwrap(); let snap=h.wait(); assert_eq!(snap.state,SchedulerState::Completed); let seen=e.starts.lock().unwrap(); assert!(seen.iter().any(|x|x=="C") && seen.iter().any(|x|x=="B")); }
    #[test] fn production_executor_runs_real_fixture() { let root=std::env::temp_dir().join(format!("clix-production-{}",std::process::id())); let _=std::fs::remove_dir_all(&root); let mut r=Registry::load(&root).unwrap(); for n in ["A","B"] { r.functions.insert(n.into(), crate::Function{name:n.into(),inputs:vec![],defaults:BTreeMap::new(),outputs:vec!["value".into()],kind:"test".into(),comment:String::new(),program:"/usr/bin/printf".into(),argv:vec!["ok".into()],resident_adapter:None,resident_ttl_secs:60,idempotent:false,resumable:false,durable_output:false}); } let s=WorkflowSpec::compile("A -> B",&r).unwrap(); let e=Arc::new(ProductionNodeExecutor::new(r,&root)); let h=Scheduler::start(s,e).unwrap(); let snap=h.wait(); assert_eq!(snap.state,SchedulerState::Completed, "events={:?}", snap.events); let _=std::fs::remove_dir_all(root); }
    #[test] fn formal_dsl_compiles_aliases_policy_and_two_roots() {
        let text = "workflow example {\n  resident a = A eager\n  resident c = C lazy\n  start → a → B → c\n  c → a\n  c → A\n  start → C → B\n  policy {\n    queue = 2\n    cycle_in_flight = 1\n    recovery = manual\n    max_iterations = 3\n    timeout = 9s\n  }\n}";
        let s = WorkflowSpec::compile(text, &reg()).unwrap();
        assert_eq!(s.policy.edge_queue_capacity, 2);
        assert_eq!(s.policy.scc_in_flight,1);
        assert_eq!(s.policy.max_iterations, Some(3));
        assert_eq!(s.policy.deadline_secs, Some(9));
        assert_eq!(s.policy.recovery,RecoveryPolicy::Manual);
        assert_eq!(s.policy.on_error,ErrorPolicy::Pause);
        assert!(s.nodes.iter().any(|n| matches!(n, NodeRef::CreateResident { base, .. } if base == "C")));
        assert!(s.nodes.iter().any(|n| matches!(n, NodeRef::ResidentInstance { base, .. } if base == "A")));
        assert_eq!(s.routes.len(), 4);
        assert_eq!(s.routes.iter().filter(|route| route.seeded).count(), 2);
    }
    #[test] fn formal_routes_without_start_subscribe_instead_of_self_seeding() {
        let text="workflow subscriptions {\n resident c = C lazy\n start -> A -> c\n c -> B\n}";
        let s=WorkflowSpec::compile(text,&reg()).unwrap();
        assert_eq!(s.routes.iter().filter(|route|route.seeded).count(),1);
        assert_eq!(s.nodes.iter().filter(|node|node.base()=="C").count(),1);
        let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None});
        let snapshot=Scheduler::start(s,e.clone()).unwrap().wait();
        assert_eq!(snapshot.state,SchedulerState::Completed);
        assert_eq!(e.starts.lock().unwrap().as_slice(),["A","C","B"]);
    }
    #[test] fn formal_workflow_requires_an_explicit_start_route() {
        let text="workflow no_seed {\n resident c = C lazy\n c -> B\n}";
        assert!(WorkflowSpec::compile(text,&reg()).is_err());
    }
    #[test] fn replay_injects_tokens_without_seeding_roots() {
        let root=std::env::temp_dir().join(format!("clix-replay-{}",std::process::id())); let _=std::fs::remove_dir_all(&root); std::fs::create_dir_all(&root).unwrap();
        let spec=WorkflowSpec::compile("A -> B",&reg()).unwrap(); let store=Arc::new(crate::workflow_store::WorkflowStore::create(&root,"wf",&spec.spec_hash,&spec).unwrap());
        let b=spec.nodes.iter().position(|n|n.base()=="B").unwrap(); let token=ValueEnvelope{value:serde_json::Value::Null,payload_class:PayloadClass::Ordinary,workflow_id:spec.spec_hash.clone(),run_id:"old-run".into(),sequence:8,iteration:0,idempotency_key:"old-run:8".into()};
        let e=Arc::new(Deterministic{starts:Mutex::new(Vec::new()),calls:AtomicUsize::new(0),fail:None}); let h=Scheduler::replay_with_store(spec,e.clone(),store,vec![(b,token)]).unwrap(); assert_eq!(h.wait().state,SchedulerState::Completed); assert_eq!(e.starts.lock().unwrap().as_slice(),["B"]); let _=std::fs::remove_dir_all(root);
    }
    #[test]fn volatile_secret_payload_fails_closed_without_persistence(){let root=std::env::temp_dir().join(format!("clix-secret-flow-{}",std::process::id()));let _=std::fs::remove_dir_all(&root);std::fs::create_dir_all(&root).unwrap();let spec=WorkflowSpec::compile("A -> B",&reg()).unwrap();let store=Arc::new(crate::workflow_store::WorkflowStore::create(&root,"wf",&spec.spec_hash,&spec).unwrap());let snap=Scheduler::start_with_store(spec,Arc::new(Volatile),store.clone()).unwrap().wait();assert_eq!(snap.state,SchedulerState::Paused);assert!(snap.events.iter().any(|event|event.kind=="persistence_failed"));let journal=std::fs::read_to_string(store.dir.join("journal.jsonl")).unwrap();assert!(!journal.contains("TOPSECRET"));drop(store);let _=std::fs::remove_dir_all(root);}
}
