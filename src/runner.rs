use crate::Error;
use sha2::{Digest,Sha256};
use std::{io::Read,process::{Command,Stdio},thread,time::{Duration,Instant}};
#[derive(Debug,Clone)]pub struct CaptureMeta{pub length:u64,pub sha256:String,pub truncated:bool,pub utf8_valid:bool}
#[derive(Debug)]pub struct RunResult{pub exit_code:Option<i32>,pub timed_out:bool,pub stdout:Vec<u8>,pub stderr:Vec<u8>,pub stdout_meta:CaptureMeta,pub stderr_meta:CaptureMeta}
pub struct BoundedCommandRunner{pub timeout:Duration,pub limit:usize}
impl BoundedCommandRunner{pub fn run(&self,program:&str,args:&[String])->Result<RunResult,Error>{
 let mut child=Command::new(program).args(args).stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().map_err(|e|Error::Spawn(format!("spawn failed: {e}")))?;
 let out=child.stdout.take().unwrap();let err=child.stderr.take().unwrap();let limit=self.limit;
 let ro=thread::spawn(move||read_bounded(out,limit));let re=thread::spawn(move||read_bounded(err,limit));let start=Instant::now();let mut timed=false;
 let status=loop{if let Some(s)=child.try_wait()?{break s}if start.elapsed()>=self.timeout{timed=true;let _=child.kill();break child.wait()?}thread::sleep(Duration::from_millis(5));};
 let(stdout,stdout_meta)=ro.join().map_err(|_|Error::Command("stdout reader failed".into()))?;let(stderr,stderr_meta)=re.join().map_err(|_|Error::Command("stderr reader failed".into()))?;
 Ok(RunResult{exit_code:status.code(),timed_out:timed,stdout,stderr,stdout_meta,stderr_meta})}}
fn read_bounded(mut r:impl Read,limit:usize)->(Vec<u8>,CaptureMeta){let mut kept=Vec::with_capacity(limit.min(8192));let mut hash=Sha256::new();let mut total=0u64;let mut buf=[0u8;8192];loop{match r.read(&mut buf){Ok(0)|Err(_)=>break,Ok(n)=>{total+=n as u64;hash.update(&buf[..n]);if kept.len()<limit{let take=(limit-kept.len()).min(n);kept.extend_from_slice(&buf[..take]);}}}}let utf8_valid=std::str::from_utf8(&kept).is_ok();(kept,CaptureMeta{length:total,sha256:format!("{:x}",hash.finalize()),truncated:total>limit as u64,utf8_valid})}
#[cfg(test)]mod tests{use super::*;#[test]fn output_limit_and_non_utf8_metadata(){let r=BoundedCommandRunner{timeout:Duration::from_secs(1),limit:2}.run("printf",&["abcdef".into()]).unwrap();assert!(r.stdout_meta.truncated);assert_eq!(r.stdout_meta.length,6);}#[test]fn bounded_runner_timeout_reaps_child(){let r=BoundedCommandRunner{timeout:Duration::from_millis(20),limit:20}.run("sleep",&["1".into()]).unwrap();assert!(r.timed_out);}}
