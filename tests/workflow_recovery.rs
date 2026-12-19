#![cfg(unix)]

use clix_core::{
    resident::{request, Command},
    workflow::WorkflowSpec,
    workflow_store::{JournalEvent, WorkflowStore},
    Function, Registry,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::{Child, Command as ProcessCommand, Stdio},
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
    daemon: Option<Child>,
}

impl Fixture {
    fn new(kind: &str) -> Self {
        let root = PathBuf::from("/private/tmp").join(format!(
            "cw-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::SeqCst)
        ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).unwrap();
        fs::write(
            root.join("Cargo.toml"),
            "[package]\nname='workflow-fixture'\nversion='0.0.0'\n",
        )
        .unwrap();
        let program = root.join("step.sh");
        fs::write(
            &program,
            format!(
                "#!/bin/sh\nprintf '%s\\n' run >> '{}'\nsleep 1\nprintf 'value=ok\\n'\n",
                root.join("calls.log").display()
            ),
        )
        .unwrap();
        fs::set_permissions(&program, fs::Permissions::from_mode(0o700)).unwrap();
        let mut registry = Registry::load(&root).unwrap();
        registry
            .register(Function {
                name: "A".into(),
                inputs: vec![],
                defaults: BTreeMap::new(),
                outputs: vec!["value".into()],
                kind: kind.into(),
                comment: "recovery fixture".into(),
                program: program.to_string_lossy().into_owned(),
                argv: vec![],
                resident_adapter: None,
                resident_ttl_secs: 60,
                idempotent: kind == "idempotent",
                resumable: kind == "idempotent",
                durable_output: true,
            })
            .unwrap();
        registry
            .register(Function {
                name: "B".into(),
                inputs: vec!["value".into()],
                defaults: BTreeMap::new(),
                outputs: vec!["value".into()],
                kind: kind.into(),
                comment: "recovery fixture downstream".into(),
                program: program.to_string_lossy().into_owned(),
                argv: vec![],
                resident_adapter: None,
                resident_ttl_secs: 60,
                idempotent: kind == "idempotent",
                resumable: kind == "idempotent",
                durable_output: true,
            })
            .unwrap();
        Self { root, daemon: None }
    }

    fn start_daemon(&mut self) {
        self.daemon = Some(
            ProcessCommand::new(env!("CARGO_BIN_EXE_clix"))
                .arg("__resident-daemon")
                .current_dir(&self.root)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
                .unwrap(),
        );
        wait_until(Duration::from_secs(3), || request(&self.root, Command::Ping).is_ok());
    }

    fn crash_daemon(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            unsafe { libc::kill(child.id() as i32, libc::SIGKILL) };
            let _ = child.wait();
        }
        wait_until(Duration::from_secs(3), || {
            request(&self.root, Command::Ping).is_err()
        });
    }

    fn stop_daemon(&mut self) {
        if let Some(mut child) = self.daemon.take() {
            let _ = request(&self.root, Command::StopAll);
            let _ = child.wait();
        }
    }

    fn start_workflow(&self) -> String {
        let registry = Registry::load(&self.root).unwrap();
        let mut spec = WorkflowSpec::compile("A -> B", &registry).unwrap();
        spec.policy.recovery = clix_core::workflow::RecoveryPolicy::AutoSafe;
        spec.refresh_hash().unwrap();
        let response = request(
            &self.root,
            Command::WorkflowStart {
                spec,
                max_iterations: None,
            },
        )
        .unwrap();
        assert!(response.ok, "{}", response.payload);
        response.payload["workflow_id"].as_str().unwrap().to_owned()
    }

    fn wait_for_lease(&self, workflow_id: &str) {
        let journal = self
            .root
            .join(".clix/workflows")
            .join(workflow_id)
            .join("journal.jsonl");
        wait_until(Duration::from_secs(3), || {
            fs::read_to_string(&journal)
                .map(|text| text.lines().any(|line|line.contains("TokenLeased")&&line.contains("\"node\":1")))
                .unwrap_or(false)
        });
    }

    fn wait_for_state(&self, workflow_id: &str, expected: &str) -> serde_json::Value {
        let mut last = serde_json::Value::Null;
        wait_until(Duration::from_secs(6), || {
            if let Ok(response) = request(
                &self.root,
                Command::WorkflowInspect {
                    workflow_id: workflow_id.into(),
                },
            ) {
                last = response.payload;
                return response.ok && last["state"] == expected;
            }
            false
        });
        last
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stop_daemon();
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn wait_until(timeout: Duration, mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + timeout;
    while !predicate() {
        assert!(Instant::now() < deadline, "condition timed out");
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn replayed_keys(root: &Path, workflow_id: &str) -> (Vec<String>, BTreeSet<String>, usize) {
    let store = WorkflowStore::open(root, workflow_id).unwrap();
    let records = store.journal().unwrap();
    let leased = records
        .iter()
        .filter_map(|record| match &record.event {
            JournalEvent::TokenLeased { token, .. } => Some(token.idempotency_key.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    let enqueued = records
        .iter()
        .filter_map(|record| match &record.event {
            JournalEvent::TokenEnqueued { token } => Some(token.idempotency_key.clone()),
            _ => None,
        })
        .collect::<BTreeSet<_>>();
    let acked = records
        .iter()
        .filter(|record| matches!(record.event, JournalEvent::TokenAcked { .. }))
        .count();
    (leased, enqueued, acked)
}

#[test]
#[ignore = "kills and restarts a real Unix-socket daemon"]
fn idempotent_crash_replays_original_token_without_reseeding_root() {
    let mut fixture = Fixture::new("idempotent");
    fixture.start_daemon();
    let workflow_id = fixture.start_workflow();
    fixture.wait_for_lease(&workflow_id);
    fixture.crash_daemon();
    fixture.start_daemon();
    fixture.wait_for_state(&workflow_id, "completed");
    fixture.stop_daemon();

    let (leased, enqueued, acked) = replayed_keys(&fixture.root, &workflow_id);
    assert_eq!(enqueued.len(), 2, "restart must not seed a new root token");
    let frequencies=leased.iter().fold(std::collections::BTreeMap::<_,usize>::new(),|mut counts,key|{*counts.entry(key).or_default()+=1;counts});
    assert_eq!(frequencies.values().filter(|count|**count>=2).count(),1,"only the interrupted downstream token should replay");
    assert_eq!(acked, 2);
}

#[test]
#[ignore = "kills and restarts a real Unix-socket daemon"]
fn non_idempotent_crash_stays_interrupted_until_explicit_duplicate_consent() {
    let mut fixture = Fixture::new("side-effect");
    fixture.start_daemon();
    let workflow_id = fixture.start_workflow();
    fixture.wait_for_lease(&workflow_id);
    fixture.crash_daemon();
    fixture.start_daemon();
    let inspected = fixture.wait_for_state(&workflow_id, "interrupted");
    assert_eq!(inspected["manual_required"], true);

    let denied = request(
        &fixture.root,
        Command::WorkflowResume {
            workflow_id: workflow_id.clone(),
            allow_duplicates: false,
        },
    )
    .unwrap();
    assert!(!denied.ok);
    let allowed = request(
        &fixture.root,
        Command::WorkflowResume {
            workflow_id: workflow_id.clone(),
            allow_duplicates: true,
        },
    )
    .unwrap();
    assert!(allowed.ok, "{}", allowed.payload);
    fixture.wait_for_state(&workflow_id, "completed");
}
