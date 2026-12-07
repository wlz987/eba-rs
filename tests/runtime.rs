use eba_rs::*;
use std::cell::RefCell;
use std::rc::Rc;

fn new_runtime() -> Runtime {
    Runtime::new(
        Bus::new(),
        Rc::new(ManualClock::new(0)),
        Rc::new(SeqIdGen::new()),
    )
    .unwrap()
}

fn drive(rt: &mut Runtime, p: &Pending, max: usize) -> Completion {
    for _ in 0..max {
        rt.advance().unwrap();
        if let Some(c) = p.peek() {
            return c;
        }
    }
    panic!("pending did not settle within {max} advances");
}

struct FinishValue(Value);
impl JobHooks for FinishValue {
    fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
        ctx.finish(ok_payload(self.0.clone()));
        Vec::new()
    }
}

fn finisher_host(actor: &str, topic: &str, value: Value) -> JobHost {
    JobHost {
        actor_id: actor.into(),
        inbox: Inbox::new(64),
        patterns: vec![parse_pattern(topic).unwrap()],
        make_job: Box::new(move |_| Box::new(FinishValue(value.clone()))),
    }
}

#[test]
fn ask_finish_settles_pending() {
    let mut rt = new_runtime();
    rt.add(finisher_host("hello", "greet", Value::Bool(true)))
        .unwrap();
    let p = rt.ask("greet", Value::Null, "caller", None);
    let c = drive(&mut rt, &p, 20);
    assert!(!c.is_timeout());
    let body = c.body.unwrap();
    assert!(is_result_ok(&body));
    assert_eq!(result_value(&body), Some(&Value::Bool(true)));
}

#[test]
fn routed_ask_times_out_at_its_deadline() {
    struct MuteJob;
    impl JobHooks for MuteJob {
        fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
            let _ = ctx.hold(LeaseOptions::default());
            Vec::new()
        }
    }
    let clock = Rc::new(ManualClock::new(0));
    let mut rt = Runtime::new(Bus::new(), clock.clone(), Rc::new(SeqIdGen::new())).unwrap();
    rt.add(JobHost {
        actor_id: "mute".into(),
        inbox: Inbox::new(64),
        patterns: vec![parse_pattern("mute").unwrap()],
        make_job: Box::new(|_| Box::new(MuteJob)),
    })
    .unwrap();
    let p = rt.ask("mute", Value::Null, "caller", Some(10));
    for _ in 0..5 {
        rt.advance().unwrap();
    }
    clock.advance(20);
    let c = drive(&mut rt, &p, 10);
    assert!(c.is_timeout());
    assert!(c.body.is_none());
}

#[test]
fn timer_resumes_held_job() {
    struct TimerJob;
    impl JobHooks for TimerJob {
        fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
            vec![ctx.timer(1)]
        }
        fn on_resume(&self, ctx: &mut Context) -> Vec<Effect> {
            ctx.finish(ok_payload(Value::Bool(true)));
            Vec::new()
        }
    }
    let clock = Rc::new(ManualClock::new(0));
    let mut rt = Runtime::new(Bus::new(), clock.clone(), Rc::new(SeqIdGen::new())).unwrap();
    rt.add(JobHost {
        actor_id: "timer".into(),
        inbox: Inbox::new(64),
        patterns: vec![parse_pattern("timer").unwrap()],
        make_job: Box::new(|_| Box::new(TimerJob)),
    })
    .unwrap();
    let p = rt.ask("timer", Value::Null, "c", None);
    for _ in 0..5 {
        rt.advance().unwrap();
    }
    assert_eq!(rt.schedule().next_deadline_ms, Some(1));
    clock.advance(5);
    let c = drive(&mut rt, &p, 10);
    assert_eq!(result_value(&c.body.unwrap()), Some(&Value::Bool(true)));
}

#[test]
fn nested_ask_propagates_via_stage_result() {
    struct InnerJob;
    impl JobHooks for InnerJob {
        fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
            ctx.finish(ok_payload(Value::Int(42)));
            Vec::new()
        }
    }
    struct OuterJob;
    impl JobHooks for OuterJob {
        fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
            vec![ctx.ask("s1", "inner", Value::Null, None).unwrap()]
        }
        fn on_stage_result(
            &self,
            ctx: &mut Context,
            _stage: &str,
            completion: Completion,
        ) -> Vec<Effect> {
            ctx.finish(completion.body.unwrap_or(Value::Null));
            Vec::new()
        }
    }
    let mut rt = new_runtime();
    rt.add(JobHost {
        actor_id: "inner".into(),
        inbox: Inbox::new(64),
        patterns: vec![parse_pattern("inner").unwrap()],
        make_job: Box::new(|_| Box::new(InnerJob)),
    })
    .unwrap();
    rt.add(JobHost {
        actor_id: "outer".into(),
        inbox: Inbox::new(64),
        patterns: vec![parse_pattern("outer").unwrap()],
        make_job: Box::new(|_| Box::new(OuterJob)),
    })
    .unwrap();
    let p = rt.ask("outer", Value::Null, "c", None);
    let c = drive(&mut rt, &p, 30);
    assert_eq!(result_value(&c.body.unwrap()), Some(&Value::Int(42)));
}

#[test]
fn silent_job_settles_with_job_silent() {
    struct SilentJob;
    impl JobHooks for SilentJob {
        fn begin(&self, _ctx: &mut Context) -> Vec<Effect> {
            Vec::new()
        }
    }
    let mut rt = new_runtime();
    rt.add(JobHost {
        actor_id: "silent".into(),
        inbox: Inbox::new(64),
        patterns: vec![parse_pattern("silent").unwrap()],
        make_job: Box::new(|_| Box::new(SilentJob)),
    })
    .unwrap();
    let p = rt.ask("silent", Value::Null, "c", None);
    let c = drive(&mut rt, &p, 20);
    assert_eq!(result_error(&c.body.unwrap()), Some("job_silent"));
}

#[test]
fn ask_with_hands_completion_to_pay() {
    let mut rt = new_runtime();
    rt.add(finisher_host("echo", "echo", Value::Int(9)))
        .unwrap();
    let got = Rc::new(RefCell::new(None));
    let sink = got.clone();
    rt.ask_with("echo", Value::Null, "caller", None, move |c| {
        *sink.borrow_mut() = Some(c);
    });
    for _ in 0..20 {
        rt.advance().unwrap();
        if got.borrow().is_some() {
            break;
        }
    }
    let guard = got.borrow();
    let c = guard.as_ref().unwrap();
    let body = c.body.clone().unwrap();
    assert_eq!(result_value(&body), Some(&Value::Int(9)));
}

#[test]
fn shutdown_idempotent_and_close_returns_abandoned() {
    let mut rt = new_runtime();
    rt.add(finisher_host("idle", "idle", Value::Bool(true)))
        .unwrap();
    rt.shutdown(None);
    rt.shutdown(None);
    assert!(rt.schedule().is_quiescent);
    assert!(rt.close(None).is_empty());
}

#[test]
fn stats_report_host_detail() {
    let mut rt = new_runtime();
    rt.add(finisher_host("echo", "echo", Value::Bool(true)))
        .unwrap();
    let p = rt.ask("echo", Value::Null, "caller", None);
    let _ = drive(&mut rt, &p, 20);
    let stats = rt.stats();
    assert_eq!(stats.hosts, 1);
    assert!(stats.hosts_detail.contains_key("echo"));
    assert_eq!(stats.active + stats.held + stats.queued, 0);
}

#[test]
fn trace_records_lifecycle_when_enabled() {
    let mut rt = new_runtime();
    rt.set_trace_capacity(16);
    rt.add(finisher_host("traced", "traced", Value::Bool(true)))
        .unwrap();
    let p = rt.ask("traced", Value::Null, "c", None);
    let _ = drive(&mut rt, &p, 20);
    let take = rt.take_trace();
    assert!(take
        .events
        .iter()
        .any(|e| matches!(e, TraceEvent::RequestAccepted { .. })));
    assert!(take
        .events
        .iter()
        .any(|e| matches!(e, TraceEvent::RequestStarted { .. })));
    assert!(take
        .events
        .iter()
        .any(|e| matches!(e, TraceEvent::RequestSettled { .. })));
}

#[test]
fn trace_is_off_by_default() {
    let mut rt = new_runtime();
    rt.add(finisher_host("t", "t", Value::Bool(true))).unwrap();
    let p = rt.ask("t", Value::Null, "c", None);
    let _ = drive(&mut rt, &p, 20);
    let take = rt.take_trace();
    assert!(take.events.is_empty());
    assert_eq!(take.dropped, 0);
}

#[test]
fn close_report_idle_runtime_is_clean() {
    let mut rt = new_runtime();
    rt.add(finisher_host("idle", "idle", Value::Bool(true)))
        .unwrap();
    let report = rt.close_report(None);
    assert!(report.abandoned.is_empty());
    assert!(report.durability_gaps.is_empty());
    assert!(report.error.is_none());
}

#[test]
fn close_report_surfaces_held_job_root_as_abandoned() {
    struct HoldJob;
    impl JobHooks for HoldJob {
        fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
            let _ = ctx.hold(LeaseOptions::default());
            Vec::new()
        }
    }
    let mut rt = new_runtime();
    rt.add(JobHost {
        actor_id: "hold".into(),
        inbox: Inbox::new(64),
        patterns: vec![parse_pattern("hold").unwrap()],
        make_job: Box::new(|_| Box::new(HoldJob)),
    })
    .unwrap();
    let _p = rt.ask("hold", Value::Null, "c", None);
    for _ in 0..5 {
        rt.advance().unwrap();
    }
    let report = rt.close_report(None);
    assert!(!report.abandoned.is_empty(), "持有作业的根应在关闭时被弃");
}

#[test]
fn host_active_limit_rejects_excess_requests() {
    struct HoldJob;
    impl JobHooks for HoldJob {
        fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
            let _ = ctx.hold(LeaseOptions::default());
            Vec::new()
        }
    }
    let mut rt = new_runtime();
    rt.add_with_options(
        JobHost {
            actor_id: "flood".into(),
            inbox: Inbox::new(64),
            patterns: vec![parse_pattern("flood").unwrap()],
            make_job: Box::new(|_| Box::new(HoldJob)),
        },
        HostOptions {
            active_limit: 1,
            ..Default::default()
        },
    )
    .unwrap();
    let _p1 = rt.ask("flood", Value::Null, "c", None);
    for _ in 0..5 {
        rt.advance().unwrap();
    }
    assert_eq!(rt.stats().rejected, 0, "槽位未满,不应拒绝");
    let _p2 = rt.ask("flood", Value::Null, "c", None);
    for _ in 0..10 {
        rt.advance().unwrap();
    }
    assert!(rt.stats().rejected >= 1, "超额请求应被宿主拒绝");
    rt.close(None);
}

#[test]
fn generation_limit_zero_admits_no_host() {
    struct Noop;
    impl JobHooks for Noop {}
    let mut rt = Runtime::with_generation_limit(
        Bus::new(),
        Rc::new(ManualClock::new(0)),
        Rc::new(SeqIdGen::new()),
        0,
    )
    .unwrap();
    let host = JobHost {
        actor_id: "x".into(),
        inbox: Inbox::new(8),
        patterns: vec![parse_pattern("x").unwrap()],
        make_job: Box::new(|_| Box::new(Noop)),
    };
    assert!(matches!(rt.add(host), Err(EbaError::Backpressure(_))));
}

#[test]
fn ask_is_rejected_on_a_closed_runtime() {
    let mut rt = new_runtime();
    rt.close(None);
    assert!(matches!(
        rt.try_ask("work", Value::Null, "c", None),
        Err(EbaError::Closed(_))
    ));
}
