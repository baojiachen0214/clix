use clix_core::{resident::{ensure_daemon, request, Command}, Error};
use std::{fs, path::Path};

pub fn run(root:&Path, args:&[String])->Result<(),Error>{
    let op=args.first().map(String::as_str).ok_or_else(||Error::Invalid("workflow command required".into()))?;
    match op {
        "check"=>{
            let file=args.get(1).ok_or_else(||Error::Invalid("workflow check needs FILE".into()))?;
            let reg=clix_core::Registry::load(root)?;
            let spec=clix_core::workflow::WorkflowSpec::compile_file(std::path::Path::new(file),&reg)?;
            println!("nodes={} edges={} routes={} roots={} sccs={} barriers={} queue={} max_iterations={}",
                spec.nodes.len(), spec.edges.len(), spec.routes.len(),
                spec.routes.iter().filter(|r| r.seeded).count(),
                spec.cycle_domains.len(), spec.barriers.len(), spec.policy.edge_queue_capacity,
                spec.policy.max_iterations.map_or_else(|| "unbounded".into(), |n| n.to_string()));
            Ok(())
        },
        "run"=>{let file=args.iter().skip(1).find(|x|!x.starts_with("--")&&x.parse::<u64>().is_err()).ok_or_else(||Error::Invalid("workflow run needs FILE".into()))?;let text=fs::read_to_string(file)?;let reg=clix_core::Registry::load(root)?;let mut spec=clix_core::workflow::WorkflowSpec::compile(&text,&reg)?;if let Some(i)=args.iter().position(|x|x=="--max-iterations"){spec.policy.max_iterations=Some(args.get(i+1).ok_or_else(||Error::Invalid("--max-iterations needs a value".into()))?.parse().map_err(|_|Error::Invalid("invalid --max-iterations".into()))?);spec.refresh_hash()?;}let _=ensure_daemon(root)?;let r=expect_ok(request(root,Command::WorkflowStart{spec,max_iterations:None})?)?;println!("{}",r.payload.get("workflow_id").and_then(|x|x.as_str()).unwrap_or(""));Ok(())},
        "list"=>call(root,Command::WorkflowList,args),
        "inspect"=>call(root,Command::WorkflowInspect{workflow_id:need(args,1)?},args),
        "pause"=>call(root,Command::WorkflowPause{workflow_id:need(args,1)?},args),
        "resume"=>resume(root,need(args,1)?,args),
        "stop"=>call(root,Command::WorkflowStop{workflow_id:need(args,1)?},args),
        "events"=>call(root,Command::WorkflowEvents{workflow_id:need(args,1)?},args),
        "gc"=>call(root,Command::WorkflowGc,args),
        _=>Err(Error::Invalid("workflow command is check/run/list/inspect/pause/resume/stop/events/gc".into()))
    }
}
fn resume(root:&Path,id:String,args:&[String])->Result<(),Error>{
    let _=ensure_daemon(root)?;
    let inspected=expect_ok(request(root,Command::WorkflowInspect{workflow_id:id.clone()})?)?;
    let manual=inspected.payload.get("manual_required").and_then(|x|x.as_bool()).unwrap_or(false);
    let confirmed=if manual { confirm_manual()? } else { false };
    if manual && !confirmed { return Err(Error::Policy("manual recovery was not confirmed".into())); }
    let r=expect_ok(request(root,Command::WorkflowResume{workflow_id:id,allow_duplicates:confirmed})?)?;
    if args.iter().any(|x|x=="--json")||true{println!("{}",r.payload)}Ok(())
}
fn confirm_manual()->Result<bool,Error>{
    #[cfg(unix)]{
        use std::io::{BufRead,Write};
        let mut tty=std::fs::OpenOptions::new().read(true).write(true).open("/dev/tty").map_err(|_|Error::Policy("manual recovery requires a foreground TTY".into()))?;
        let fd=std::os::fd::AsRawFd::as_raw_fd(&tty);
        if unsafe{libc::isatty(fd)}==0{return Err(Error::Policy("manual recovery requires a foreground TTY".into()));}
        tty.write_all(b"Workflow may repeat an external side effect or lost resident state. Type yes to resume: ").map_err(Error::Io)?;tty.flush().map_err(Error::Io)?;
        let mut answer=String::new();std::io::BufReader::new(&mut tty).read_line(&mut answer).map_err(Error::Io)?;
        Ok(matches!(answer.trim(),"yes"|"YES"))
    }
    #[cfg(not(unix))]{Err(Error::Policy("manual recovery requires a foreground TTY".into()))}
}
fn need(a:&[String],i:usize)->Result<String,Error>{a.get(i).cloned().ok_or_else(||Error::Invalid("workflow command needs ID".into()))}
fn expect_ok(r:clix_core::resident::Response)->Result<clix_core::resident::Response,Error>{if r.ok{Ok(r)}else{Err(Error::Command(r.payload.get("error").and_then(|x|x.as_str()).unwrap_or("workflow daemon request failed").into()))}}
fn call(root:&Path,c:Command,args:&[String])->Result<(),Error>{let _=ensure_daemon(root)?;let r=expect_ok(request(root,c)?)?;if args.iter().any(|x|x=="--json")||true{println!("{}",r.payload)}Ok(())}
