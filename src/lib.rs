use std::{collections::BTreeMap, fmt, fs, path::{Path, PathBuf}, process::Command};
pub mod vault;
pub mod storage;
pub mod events;
pub mod runner;
pub mod resident;
pub mod daemon2;
pub mod recipe;
pub mod workflow;
pub mod workflow_store;
#[cfg(test)] mod regression_tests;
#[cfg(test)] mod recipe_more_tests;

#[derive(Default, Debug, Clone)]
pub struct RunScope { values: BTreeMap<String,String> }
impl RunScope { pub fn set(&mut self,k:impl Into<String>,v:impl Into<String>){self.values.insert(k.into(),v.into());} pub fn get(&self,k:&str)->Option<&str>{self.values.get(k).map(String::as_str)} }

pub struct SessionStore { root: PathBuf }
impl SessionStore {
 pub fn open(root: impl AsRef<Path>)->Result<Self,Error>{let root=root.as_ref().join(".clix");fs::create_dir_all(&root)?;#[cfg(unix)]{use std::os::unix::fs::PermissionsExt;fs::set_permissions(&root,fs::Permissions::from_mode(0o700))?;}Ok(Self{root})}
 fn path(&self)->PathBuf{self.root.join("session.db")}
 pub fn set(&self,name:&str,value:&str,ttl_secs:u64)->Result<(),Error>{let now=unix_now();let mut m=self.read()?;m.insert(name.into(),format!("{}\t{}\t{}",value,now,now+ttl_secs));self.write(&m)}
 pub fn get(&self,name:&str)->Result<Option<String>,Error>{let mut m=self.read()?;if let Some(v)=m.get_mut(name){let p:Vec<_>=v.split('\t').collect();if p.len()==3&&p[2].parse::<u64>().unwrap_or(0)>=unix_now(){return Ok(Some(p[0].into()))}m.remove(name);self.write(&m)?;}Ok(None)}
 pub fn drop(&self,name:&str)->Result<(),Error>{let mut m=self.read()?;m.remove(name);self.write(&m)}
 pub fn gc(&self)->Result<(),Error>{let mut m=self.read()?;let n=unix_now();m.retain(|_,v|v.split('\t').nth(2).and_then(|x|x.parse().ok()).unwrap_or(0)>=n);self.write(&m)}
 fn read(&self)->Result<BTreeMap<String,String>,Error>{let mut m=BTreeMap::new();if let Ok(s)=fs::read_to_string(self.path()){for l in s.lines(){if let Some((k,v))=l.split_once('\t'){m.insert(k.into(),v.into());}}}Ok(m)}
 fn write(&self,m:&BTreeMap<String,String>)->Result<(),Error>{atomic_write(&self.path(),&m.iter().map(|(k,v)|format!("{k}\t{v}")).collect::<Vec<_>>().join("\n"))}
}
pub struct PersistentStore{root:PathBuf}
impl PersistentStore{pub fn open(root:impl AsRef<Path>)->Result<Self,Error>{let s=SessionStore::open(root)?;Ok(Self{root:s.root})}fn path(&self)->PathBuf{self.root.join("vars.db")}pub fn set(&self,k:&str,v:&str)->Result<(),Error>{let mut m=self.read();m.insert(k.into(),v.into());self.write(&m)}pub fn get(&self,k:&str)->Option<String>{self.read().remove(k)}pub fn delete(&self,k:&str)->Result<(),Error>{let mut m=self.read();m.remove(k);self.write(&m)}pub fn list(&self)->Vec<String>{self.read().keys().cloned().collect()}fn read(&self)->BTreeMap<String,String>{fs::read_to_string(self.path()).unwrap_or_default().lines().filter_map(|l|l.split_once('\t').map(|(k,v)|(k.into(),v.into()))).collect()}fn write(&self,m:&BTreeMap<String,String>)->Result<(),Error>{atomic_write(&self.path(),&m.iter().map(|(k,v)|format!("{k}\t{v}")).collect::<Vec<_>>().join("\n"))}}
fn unix_now()->u64{std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap_or_default().as_secs()}
fn atomic_write(path:&Path,data:&str)->Result<(),Error>{let tmp=path.with_extension("tmp");fs::write(&tmp,data)?;#[cfg(unix)]{use std::os::unix::fs::PermissionsExt;fs::set_permissions(&tmp,fs::Permissions::from_mode(0o600))?;}fs::rename(tmp,path)?;Ok(())}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Function {
    pub name: String,
    pub inputs: Vec<String>,
    pub defaults: BTreeMap<String, String>,
    pub outputs: Vec<String>,
    pub kind: String,
    pub comment: String,
    pub program: String,
    pub argv: Vec<String>,
    pub resident_adapter: Option<String>,
    pub resident_ttl_secs: u64,
    /// Recovery capabilities are opt-in.  Category/type metadata must never
    /// silently authorize replaying an external side effect.
    pub idempotent: bool,
    pub resumable: bool,
    pub durable_output: bool,
}

#[derive(Debug)]
pub enum Error { Invalid(String), Integrity(String), Io(std::io::Error), UnknownFunction(String), MissingInput(String), Command(String), Spawn(String), NonzeroExit(String), Timeout(String), OutputLimit(String), Policy(String), Vault(String), Registry(String), Protocol(String), Internal(String) }
impl Error { pub fn exit_code(&self)->i32{match self{Self::Invalid(_)|Self::UnknownFunction(_)|Self::MissingInput(_)=>2,Self::Policy(_)|Self::Registry(_)=>3,Self::Vault(_)=>4,Self::Spawn(_)|Self::NonzeroExit(_)|Self::Command(_)=>5,Self::Timeout(_)=>6,Self::Integrity(_)|Self::Io(_)|Self::OutputLimit(_)|Self::Protocol(_)|Self::Internal(_)=>70}} }
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { match self {
        Error::Invalid(s) | Error::Integrity(s) | Error::UnknownFunction(s) | Error::MissingInput(s) | Error::Command(s) | Error::Spawn(s) | Error::NonzeroExit(s) | Error::Timeout(s) | Error::OutputLimit(s) | Error::Policy(s) | Error::Vault(s) | Error::Registry(s) | Error::Protocol(s) | Error::Internal(s) => write!(f, "{s}"),
        Error::Io(e) => write!(f, "{e}"),
    }}
}
impl std::error::Error for Error {}
impl From<std::io::Error> for Error { fn from(e: std::io::Error) -> Self { Self::Io(e) } }

pub fn parse_definition(s: &str) -> Result<Function, Error> {
    let delimiter = s.find("]:" ).ok_or_else(|| Error::Invalid("definition needs ']:'.".into()))?;
    let spec = s[..delimiter + 1].trim();
    let command = s[delimiter + 2..].trim();
    let open = spec.find('[').ok_or_else(|| Error::Invalid("missing input list".into()))?;
    let close = matching_bracket(spec, open)?;
    let inputs = &spec[open+1..close];
    let rest = &spec[close+1..];
    let out_open = rest.find('[').ok_or_else(|| Error::Invalid("missing output list".into()))?;
    let out_close = matching_bracket(rest, out_open)?;
    let name = rest[..out_open].trim().to_string();
    if name.is_empty() { return Err(Error::Invalid("function name is empty".into())); }
    let outputs = split_csv(&rest[out_open+1..out_close]);
    let metadata = rest[out_close+1..].trim();
    let (kind, comment) = metadata.strip_prefix('[').and_then(|x| x.strip_suffix(']')).map(|x| {
        let mut p = x.splitn(2, ':'); (p.next().unwrap_or("default").trim().to_string(), p.next().unwrap_or("").trim().to_string())
    }).unwrap_or(("default".into(), "".into()));
    let mut defaults = BTreeMap::new(); let mut required = Vec::new();
    let (required_part, default_part) = inputs.split_once(';').unwrap_or((inputs, ""));
    for item in split_csv(required_part) { let key = item.trim().to_string(); if !key.is_empty() { required.push(key); } }
    for item in split_csv(default_part) { let mut p = item.splitn(2, '='); let key = p.next().unwrap().trim().to_string(); if key.is_empty() { continue; } if let Some(v)=p.next() { defaults.insert(key, unquote(v.trim())); } }
    let mut words = shell_words(command)?; let program = words.remove(0); let argv = words;
    let known: std::collections::BTreeSet<_> = required.iter().chain(defaults.keys()).collect();
    for word in &argv { if let Some(key)=word.strip_prefix('[').and_then(|x|x.strip_suffix(']')) { if !known.contains(&key.to_string()) { return Err(Error::Invalid(format!("unknown template parameter: {key}"))); } } }
    Ok(Function { name, inputs: required, defaults, outputs, kind, comment, program, argv, resident_adapter: None, resident_ttl_secs: 3600, idempotent: false, resumable: false, durable_output:false })
}

fn matching_bracket(s: &str, start: usize) -> Result<usize, Error> { s[start..].find(']').map(|x| start+x).ok_or_else(|| Error::Invalid("unclosed bracket".into())) }
fn split_csv(s: &str) -> Vec<String> { let mut out=Vec::new(); let mut cur=String::new(); let mut quote=None; for c in s.chars(){match (quote,c){(Some(q),x) if x==q=>{quote=None;cur.push(c)},(_, '"')|(_, '\'')=>{quote=Some(c);cur.push(c)},(_,',') if quote.is_none()=>{if !cur.trim().is_empty(){out.push(cur.trim().into())}cur.clear()},(_,x)=>cur.push(x)}} if !cur.trim().is_empty(){out.push(cur.trim().into())} out }
fn unquote(s: &str) -> String { s.strip_prefix('"').and_then(|x| x.strip_suffix('"')).or_else(|| s.strip_prefix('\'').and_then(|x| x.strip_suffix('\''))).unwrap_or(s).to_string() }
fn shell_words(s: &str) -> Result<Vec<String>, Error> { let mut out=Vec::new(); let mut cur=String::new(); let mut quote=None; for c in s.chars() { match (quote,c) { (Some(q), x) if x==q => quote=None, (_, '"') | (_, '\'') => quote=Some(c), (_, x) if x.is_whitespace() && quote.is_none() => { if !cur.is_empty(){out.push(cur);cur=String::new();} }, _=>cur.push(c) } } if quote.is_some(){return Err(Error::Invalid("unterminated quote".into()));} if !cur.is_empty(){out.push(cur);} if out.is_empty(){return Err(Error::Invalid("command is empty".into()));} Ok(out) }

pub struct Registry { pub path: PathBuf, pub functions: BTreeMap<String, Function> }
impl Registry {
    pub fn load(root: impl AsRef<Path>) -> Result<Self, Error> { let path=root.as_ref().join(".clix").join("functions.db"); let mut r=Self{path,functions:BTreeMap::new()}; if let Ok(s)=fs::read_to_string(&r.path){ for line in s.lines(){ if !line.trim().is_empty(){ let f=parse_record(line)?; r.functions.insert(f.name.clone(),f); }}} Ok(r) }
    pub fn save(&self) -> Result<(), Error> { if let Some(p)=self.path.parent(){fs::create_dir_all(p)?;} let body=self.functions.values().map(record).collect::<Vec<_>>().join("\n"); fs::write(&self.path, body+"\n").map_err(Into::into) }
    pub fn register(&mut self, f: Function) -> Result<(), Error> { self.functions.insert(f.name.clone(),f); self.save() }
    pub fn run(&self, name:&str, values:BTreeMap<String,String>) -> Result<Vec<String>, Error> { let f=self.functions.get(name).ok_or_else(||Error::UnknownFunction(name.into()))?; let mut vals=values; for (k,v) in &f.defaults { vals.entry(k.clone()).or_insert(v.clone()); } for k in &f.inputs { if !vals.contains_key(k){return Err(Error::MissingInput(k.clone()));} } let args=f.argv.iter().map(|a| if let Some(k)=a.strip_prefix('[').and_then(|x|x.strip_suffix(']')) { vals.get(k).cloned().unwrap_or_else(||a.clone()) } else { a.clone() }).collect::<Vec<_>>(); let status=Command::new(&f.program).args(args).status().map_err(|e|Error::Command(format!("could not execute {}: {e}",f.program)))?; if !status.success(){return Err(Error::Command(format!("{} exited with {}",f.program,status)))} Ok(f.outputs.clone()) }
}
fn esc(s:&str)->String{s.replace('\\',"\\\\").replace('\t',"\\t").replace('\n',"\\n")}
fn record(f:&Function)->String{ let d=f.defaults.iter().map(|(k,v)|format!("{}={}",esc(k),esc(v))).collect::<Vec<_>>().join(","); format!("{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",esc(&f.name),f.inputs.join(","),d,f.outputs.join(","),esc(&f.kind),esc(&f.comment),esc(&f.program),f.argv.iter().map(|x|esc(x)).collect::<Vec<_>>().join(" "),f.resident_adapter.clone().unwrap_or_default(),f.resident_ttl_secs,f.idempotent,f.resumable,f.durable_output) }
fn parse_record(s:&str)->Result<Function,Error>{ let p=s.split('\t').collect::<Vec<_>>(); if p.len()<8{return Err(Error::Invalid("corrupt registry".into()))} let mut defaults=BTreeMap::new(); for x in p[2].split(','){if let Some((k,v))=x.split_once('='){defaults.insert(k.into(),v.into());}} Ok(Function{name:p[0].into(),inputs:split_csv(p[1]),defaults,outputs:split_csv(p[3]),kind:p[4].into(),comment:p[5].into(),program:p[6].into(),argv:if p[7].is_empty(){vec![]}else{p[7].split_whitespace().map(String::from).collect()},resident_adapter:p.get(8).filter(|x|!x.is_empty()).map(|x|x.to_string()),resident_ttl_secs:p.get(9).and_then(|x|x.parse().ok()).unwrap_or(3600),idempotent:p.get(10).is_some_and(|x|*x=="true"),resumable:p.get(11).is_some_and(|x|*x=="true"),durable_output:p.get(12).is_some_and(|x|*x=="true")}) }

pub fn parse_call(s:&str)->Result<(BTreeMap<String,String>,Vec<String>),Error>{ let mut text=s.trim().strip_prefix("clix ").unwrap_or(s.trim()).trim(); let mut vals=BTreeMap::new(); let mut funcs=Vec::new(); while !text.is_empty(){ if text.starts_with('['){let end=matching_bracket(text,0)?; for x in split_csv(&text[1..end]){let mut p=x.splitn(2,'='); let k=p.next().unwrap().trim(); if let Some(v)=p.next(){vals.insert(k.into(),unquote(v.trim()));} else {vals.insert(format!("_pos{}",vals.len()),k.into());}} text=text[end+1..].trim();} else { let t=text.strip_prefix("->").unwrap_or(text).trim(); let end=t.find("->").unwrap_or(t.len()); let token=t[..end].trim(); if !token.is_empty(){funcs.push(token.into());} text=t[end..].trim(); } } if funcs.is_empty(){return Err(Error::Invalid("no function in call".into()));} Ok((vals,funcs)) }

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stage { pub name: String, pub args: Vec<String>, pub named: BTreeMap<String,String>, pub outputs: Vec<String> }

pub fn parse_bare_pipeline(s:&str)->Result<Vec<Stage>,Error>{
    let parts:Vec<&str>=s.split("::").map(str::trim).filter(|x|!x.is_empty()).collect(); if parts.len()<2{return Err(Error::Invalid("bare syntax needs ':: function'".into()));}
    let (args,named)=parse_args(parts[0]); let mut out=Vec::new();
    for (i,p) in parts[1..].iter().enumerate(){let mut q=p.splitn(2,':');let name=q.next().unwrap().trim();if name.is_empty(){return Err(Error::Invalid("empty function stage".into()));}let outputs=q.next().map(split_csv).unwrap_or_default();out.push(Stage{name:name.into(),args:if i==0{args.clone()}else{Vec::new()},named:if i==0{named.clone()}else{BTreeMap::new()},outputs});} Ok(out)
}
pub fn parse_to_pipeline(s:&str)->Result<Vec<Stage>,Error>{
 let parts:Vec<&str>=s.split(" to ").map(str::trim).collect(); if parts.len()<2{return Err(Error::Invalid("expected 'to FUNCTION'".into()));} let (args,named)=parse_args(parts[0]); let mut stages=Vec::new(); for (i,p) in parts[1..].iter().enumerate(){let mut q=p.splitn(2," as ");let name=q.next().unwrap().trim();if name.is_empty(){return Err(Error::Invalid("missing function after to".into()));}let outputs=q.next().map(split_csv).unwrap_or_default();stages.push(Stage{name:name.into(),args:if i==0{args.clone()}else{Vec::new()},named:if i==0{named.clone()}else{BTreeMap::new()},outputs});}Ok(stages)
}

pub fn parse_structured_definition(a:&[String])->Result<Function,Error>{
    let name=a.first().ok_or_else(||Error::Invalid("define needs a function name".into()))?.clone(); let mut inputs=Vec::new();let mut defaults=BTreeMap::new();let mut outputs=Vec::new();let mut kind="default".into();let mut comment=String::new();let mut resident_adapter=None;let mut resident_ttl_secs=3600;let(mut idempotent,mut resumable,mut durable_output)=(false,false,false);let sep=a.iter().position(|x|x=="--").ok_or_else(||Error::Invalid("define needs '-- command'".into()))?;let mut i=1;while i<sep{match a[i].as_str(){"--inputs"=>{i+=1;inputs=split_csv(a.get(i).ok_or_else(||Error::Invalid("missing inputs".into()))?)},"--default"=>{i+=1;let (k,v)=a.get(i).and_then(|x|x.split_once('=')).ok_or_else(||Error::Invalid("default needs name=value".into()))?;defaults.insert(k.into(),unquote(v));},"--outputs"=>{i+=1;outputs=split_csv(a.get(i).ok_or_else(||Error::Invalid("missing outputs".into()))?)},"--type"=>{i+=1;kind=a.get(i).cloned().ok_or_else(||Error::Invalid("missing type".into()))?},"--comment"=>{i+=1;comment=a.get(i).cloned().ok_or_else(||Error::Invalid("missing comment".into()))?},"--resident"=>{i+=1;resident_adapter=a.get(i).cloned()},"--resident-ttl"=>{i+=1;resident_ttl_secs=a.get(i).and_then(|x|x.parse().ok()).ok_or_else(||Error::Invalid("invalid resident ttl".into()))?},"--idempotent"=>idempotent=true,"--resumable"=>resumable=true,"--durable-output"=>durable_output=true,x=>return Err(Error::Invalid(format!("unknown define option: {x}")))}i+=1;}if resumable&&!idempotent{return Err(Error::Invalid("--resumable requires --idempotent".into()))}let mut cmd=a[sep+1..].to_vec();if cmd.is_empty(){return Err(Error::Invalid("empty command".into()));}let program=cmd.remove(0);let argv=cmd.into_iter().map(|x|if x.starts_with('%')&&x.ends_with('%'){format!("[{}]",&x[1..x.len()-1])}else{x}).collect();Ok(Function{name,inputs,defaults,outputs,kind,comment,program,argv,resident_adapter,resident_ttl_secs,idempotent,resumable,durable_output})
}

pub fn parse_pipeline(s: &str) -> Result<(BTreeMap<String,String>, Vec<Stage>), Error> {
    let normalized=s.replace('→', "->"); let text=normalized.trim().strip_prefix("clix ").unwrap_or(normalized.trim()).trim();
    let pieces: Vec<&str> = if text.contains("->") { text.split("->").map(str::trim).filter(|x|!x.is_empty()).collect() } else { vec![text] };
    let mut initial=BTreeMap::new(); let mut stages=Vec::new();
    for (i,piece) in pieces.iter().enumerate() {
        if piece.starts_with('[') {
            let end=matching_bracket(piece,0)?; let inside=&piece[1..end];
            if i==0 || stages.is_empty() && !piece[end+1..].trim().is_empty() {
                let tail=piece[end+1..].trim();
                if tail.is_empty() { let(args,named)=parse_args(inside);initial.extend(named);for(n,x)in args.into_iter().enumerate(){initial.insert(format!("_pos{n}"),x);}continue; }
                let (args,named)=parse_args(inside); let (name,outputs)=if let Some(p)=tail.find('['){let e=matching_bracket(tail,p)?;(tail[..p].trim().to_string(),split_csv(&tail[p+1..e]))}else{(tail.to_string(),Vec::new())}; stages.push(Stage{name,args,named,outputs}); continue;
            }
            if let Some(last)=stages.last_mut(){ last.outputs=split_csv(inside); }
        } else {
            let (head,out)=if let Some(pos)=piece.find('['){(&piece[..pos], Some(&piece[pos..]))}else{(*piece,None)};
            let name=head.trim(); if name.is_empty(){continue;}
            let outputs=out.map(|x|{let e=matching_bracket(x,0).unwrap_or(x.len()-1);split_csv(&x[1..e])}).unwrap_or_default();
            stages.push(Stage{name:name.to_string(),args:Vec::new(),named:BTreeMap::new(),outputs});
        }
    }
    if stages.is_empty(){return Err(Error::Invalid("no function in call".into()));}
    if let Some(first)=stages.first_mut(){ if !initial.is_empty(){ first.args=initial.values().cloned().collect(); first.named.extend(initial.clone()); } }
    Ok((initial,stages))
}
fn parse_args(s:&str)->(Vec<String>,BTreeMap<String,String>){let mut args=Vec::new();let mut named=BTreeMap::new();for (i,x) in split_csv(s).into_iter().enumerate(){if let Some((k,v))=x.split_once('='){named.insert(k.trim().into(),unquote(v.trim()));}else{args.push(unquote(x.trim()));named.insert(format!("_pos{i}"),unquote(x.trim()));}}(args,named)}

impl Registry {
    pub fn execute_pipeline(&self, stages:&[Stage]) -> Result<BTreeMap<String,String>,Error> {
        let mut carry: BTreeMap<String,String>=BTreeMap::new();
        for (index,stage) in stages.iter().enumerate() {
            let base=stage.name.rsplit_once('#').map(|x|x.0).unwrap_or(&stage.name);let f=self.functions.get(base).ok_or_else(||Error::UnknownFunction(stage.name.clone()))?;
            let mut values=stage.named.clone();
            for (n,v) in stage.args.iter().enumerate(){values.entry(format!("_pos{n}")).or_insert(v.clone());}
            if index>0 { for (n,k) in f.inputs.iter().enumerate(){ if !values.contains_key(k){ if let Some(v)=carry.get(k).or_else(||carry.get(&format!("_pos{n}"))).or_else(||carry.values().nth(n)){values.insert(k.clone(),v.clone());} } } }
            for (n,k) in f.inputs.iter().enumerate(){ if !values.contains_key(k){if let Some(v)=values.get(&format!("_pos{n}")){values.insert(k.clone(),v.clone());}} }
            for (k,v) in &f.defaults{values.entry(k.clone()).or_insert(v.clone());}
            for k in &f.inputs{if !values.contains_key(k){return Err(Error::MissingInput(format!("{}: {k}",stage.name)));}}
            if stage.name.contains('#'){#[cfg(unix)]{let project=self.path.parent().and_then(|x|x.parent()).ok_or_else(||Error::Registry("invalid registry path".into()))?;crate::resident::ensure_daemon(project)?;let inputs=serde_json::to_value(&values).map_err(|_|Error::Internal("resident input serialization failed".into()))?;let response=crate::resident::request(project,crate::resident::Command::Invoke{instance:stage.name.clone(),inputs})?;if !response.ok{return Err(Error::Command(response.payload.to_string()))}let echo=response.payload.get("echo").and_then(|x|x.as_object()).ok_or_else(||Error::Protocol("resident response missing echo".into()))?;carry.clear();for(n,k)in f.outputs.iter().enumerate(){if let Some(v)=echo.get(k).or_else(||echo.values().nth(n)){carry.insert(k.clone(),v.as_str().map(str::to_string).unwrap_or_else(||v.to_string()));}}}#[cfg(not(unix))]{return Err(Error::Policy("resident runtime requires Unix".into()))}}else{let args=f.argv.iter().map(|a|if let Some(k)=a.strip_prefix('[').and_then(|x|x.strip_suffix(']')){values.get(k).cloned().unwrap_or_default()}else{a.clone()}).collect::<Vec<_>>();let out=crate::runner::BoundedCommandRunner{timeout:std::time::Duration::from_secs(30),limit:1024*1024}.run(&f.program,&args)?;if out.timed_out{return Err(Error::Timeout(format!("{} timed out",f.program)))}if out.stdout_meta.truncated||out.stderr_meta.truncated{return Err(Error::OutputLimit(format!("{} exceeded output limit",f.program)))}if out.exit_code!=Some(0){return Err(Error::NonzeroExit(format!("{} exited with {:?}",f.program,out.exit_code)));}let text=std::str::from_utf8(&out.stdout).map_err(|_|Error::Command("command output is not valid UTF-8 for this adapter".into()))?;carry=parse_outputs(text,&f.outputs);}
            for (n,k) in f.outputs.iter().enumerate(){ if !carry.contains_key(k) && !carry.contains_key(&format!("_pos{n}")){ return Err(Error::Command(format!("output missing: {k}"))); } }
            if !stage.outputs.is_empty(){let mut selected=BTreeMap::new();for (n,k) in stage.outputs.iter().enumerate(){let plain=k.trim_end_matches('#');if let Some(v)=carry.get(plain).or_else(||f.outputs.get(n).and_then(|x|carry.get(x))).or_else(||carry.get(&format!("_pos{n}"))){selected.insert(plain.to_string(),v.clone());if k.ends_with('#'){let project=self.path.parent().and_then(|x|x.parent()).ok_or_else(||Error::Registry("invalid registry path".into()))?;crate::storage::VariableStore::open(project)?.session().set(plain,v,Some(f.resident_ttl_secs))?;}}}carry=selected;}
        }
        Ok(carry)
    }
}
fn parse_outputs(text:&str,names:&[String])->BTreeMap<String,String>{let mut out=BTreeMap::new();let mut positional=Vec::new();for line in text.lines(){if let Some((k,v))=line.split_once('='){out.insert(k.trim().into(),v.trim().into());}else if !line.is_empty(){positional.push(line.trim().to_string());}}for (i,v) in positional.into_iter().enumerate(){if let Some(k)=names.get(i){out.insert(k.clone(),v.clone());}out.insert(format!("_pos{i}"),v);}out}

    #[cfg(test)] mod tests { use super::*; #[test] fn definition(){let f=parse_definition("[text, fig; out=\"x\"]fun[out][media: hi]:printf --in [text] [fig] --out [out]").unwrap();assert_eq!(f.defaults["out"],"x");assert!(!f.idempotent&&!f.resumable&&!f.durable_output);} #[test] fn pipeline_syntax(){let (_,p)=parse_pipeline("[a,b] -> fun -> [o] -> fun2").unwrap();assert_eq!(p.len(),2);} #[test] fn resident_fields_roundtrip(){let root=std::env::temp_dir().join(format!("clix-reg-{}",std::process::id()));let _=fs::remove_dir_all(&root);let mut r=Registry::load(&root).unwrap();let mut f=parse_definition("[a]fun[o][x: y]:printf [a]").unwrap();f.resident_adapter=Some("framed-v1".into());f.resident_ttl_secs=9;f.idempotent=true;f.resumable=true;f.durable_output=true;r.register(f).unwrap();let x=Registry::load(&root).unwrap();assert_eq!(x.functions["fun"].resident_adapter.as_deref(),Some("framed-v1"));assert_eq!(x.functions["fun"].resident_ttl_secs,9);assert!(x.functions["fun"].idempotent&&x.functions["fun"].resumable&&x.functions["fun"].durable_output);let _=fs::remove_dir_all(root);} #[test]fn resumable_requires_idempotent(){let args=vec!["f".into(),"--resumable".into(),"--".into(),"/usr/bin/true".into()];assert!(parse_structured_definition(&args).is_err());} }
