use eba_rs::*;
use std::collections::BTreeMap;
use std::rc::Rc;

struct AddInput(i64, i64);
#[derive(Debug, PartialEq)]
struct Sum(i64);

struct Add;
impl TypedRequest for Add {
    type Input = AddInput;
    type Output = Sum;
    const TOPIC: &'static str = "math.add";
    fn encode(input: AddInput) -> Value {
        let mut m = BTreeMap::new();
        m.insert("a".into(), Value::Int(input.0));
        m.insert("b".into(), Value::Int(input.1));
        Value::Map(m)
    }
    fn decode(value: &Value) -> Result<Sum, String> {
        match value {
            Value::Int(n) => Ok(Sum(*n)),
            other => Err(format!("expected int sum, got {other:?}")),
        }
    }
}

struct Adder;
impl JobHooks for Adder {
    fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
        let payload = ctx.root().payload.clone();
        let num = |key: &str| {
            payload
                .as_map()
                .and_then(|m| m.get(key))
                .and_then(|v| match v {
                    Value::Int(n) => Some(*n),
                    _ => None,
                })
        };
        match (num("a"), num("b")) {
            (Some(_), Some(b)) if b < 0 => ctx.finish(err_payload("negative operand")),
            (Some(a), Some(b)) => ctx.finish(ok_payload(Value::Int(a + b))),
            _ => {}
        }
        Vec::new()
    }
}

fn adder_runtime() -> Runtime {
    let mut rt = Runtime::new(
        Bus::new(),
        Rc::new(ManualClock::new(0)),
        Rc::new(SeqIdGen::new()),
    )
    .unwrap();
    rt.add(JobHost {
        actor_id: "calc".into(),
        inbox: Inbox::new(8),
        patterns: vec![parse_pattern("math.**").unwrap()],
        make_job: Box::new(|_| Box::new(Adder)),
    })
    .unwrap();
    rt
}

fn settle_typed<R: TypedRequest>(
    rt: &mut Runtime,
    typed: &TypedPending<R>,
) -> Option<TypedOutcome<R::Output>> {
    for _ in 0..30 {
        rt.advance().unwrap();
        if typed.pending().is_ready() {
            return typed.read();
        }
    }
    None
}

#[test]
fn typed_success_decodes_and_keeps_completion() {
    let mut rt = adder_runtime();
    let typed = ask_typed::<Add>(
        |topic, payload| rt.try_ask(topic, payload, "caller", None),
        AddInput(2, 3),
    )
    .unwrap();
    match settle_typed(&mut rt, &typed).expect("outcome") {
        TypedOutcome::Success { value, completion } => {
            assert_eq!(value, Sum(5));
            assert!(is_result_ok(&completion.body.unwrap()));
        }
        _ => panic!("expected success"),
    }
}

#[test]
fn typed_read_consumes_the_settlement() {
    let mut rt = adder_runtime();
    let typed = ask_typed::<Add>(
        |topic, payload| rt.try_ask(topic, payload, "caller", None),
        AddInput(1, 1),
    )
    .unwrap();
    for _ in 0..30 {
        rt.advance().unwrap();
        if typed.pending().is_ready() {
            break;
        }
    }
    assert!(typed.read().is_some());
    assert!(typed.read().is_none());
}

#[test]
fn typed_business_error_is_unsuccessful() {
    let mut rt = adder_runtime();
    let typed = ask_typed::<Add>(
        |topic, payload| rt.try_ask(topic, payload, "caller", None),
        AddInput(1, -1),
    )
    .unwrap();
    match settle_typed(&mut rt, &typed).expect("outcome") {
        TypedOutcome::Unsuccessful(completion) => {
            assert_eq!(
                result_error(&completion.body.unwrap()),
                Some("negative operand")
            );
        }
        _ => panic!("expected unsuccessful"),
    }
}

struct Unrouted;
impl TypedRequest for Unrouted {
    type Input = AddInput;
    type Output = Sum;
    const TOPIC: &'static str = "sparse.missing";
    fn encode(input: AddInput) -> Value {
        Add::encode(input)
    }
    fn decode(value: &Value) -> Result<Sum, String> {
        Add::decode(value)
    }
}

#[test]
fn typed_unrouted_is_unsuccessful_with_no_body() {
    let mut rt = adder_runtime();
    let typed = ask_typed::<Unrouted>(
        |topic, payload| rt.try_ask(topic, payload, "caller", None),
        AddInput(1, 1),
    )
    .unwrap();
    match settle_typed(&mut rt, &typed).expect("outcome") {
        TypedOutcome::Unsuccessful(completion) => {
            assert!(completion.body.is_none());
        }
        _ => panic!("expected unsuccessful"),
    }
}

struct StrHost;
impl JobHooks for StrHost {
    fn begin(&self, ctx: &mut Context) -> Vec<Effect> {
        ctx.finish(ok_payload(Value::Str("hello".into())));
        Vec::new()
    }
}

struct IntExpect;
impl TypedRequest for IntExpect {
    type Input = ();
    type Output = i64;
    const TOPIC: &'static str = "str.topic";
    fn encode(_input: ()) -> Value {
        Value::Null
    }
    fn decode(value: &Value) -> Result<i64, String> {
        match value {
            Value::Int(n) => Ok(*n),
            _ => Err("expected int".into()),
        }
    }
}

#[test]
fn typed_decode_failure_is_reported_separately() {
    let mut rt = Runtime::new(
        Bus::new(),
        Rc::new(ManualClock::new(0)),
        Rc::new(SeqIdGen::new()),
    )
    .unwrap();
    rt.add(JobHost {
        actor_id: "str".into(),
        inbox: Inbox::new(8),
        patterns: vec![parse_pattern("str.topic").unwrap()],
        make_job: Box::new(|_| Box::new(StrHost)),
    })
    .unwrap();
    let typed = ask_typed::<IntExpect>(
        |topic, payload| rt.try_ask(topic, payload, "caller", None),
        (),
    )
    .unwrap();
    match settle_typed(&mut rt, &typed).expect("outcome") {
        TypedOutcome::DecodeFailed { error, .. } => assert_eq!(error, "expected int"),
        _ => panic!("expected decode failure"),
    }
}
