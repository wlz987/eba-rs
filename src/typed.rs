use crate::envelope::Completion;
use crate::errors::Result;
use crate::prelude::String;
use crate::runtime::Pending;
use crate::value::{is_result_ok, result_value, Value};

pub trait TypedRequest {
    type Input;
    type Output;
    const TOPIC: &'static str;
    fn encode(input: Self::Input) -> Value;
    fn decode(value: &Value) -> core::result::Result<Self::Output, String>;
}

pub struct TypedPending<R: TypedRequest> {
    pending: Pending,
    _contract: core::marker::PhantomData<fn() -> R>,
}

impl<R: TypedRequest> TypedPending<R> {
    pub fn pending(&self) -> &Pending {
        &self.pending
    }
    pub fn read(&self) -> Option<TypedOutcome<R::Output>> {
        self.pending.ready().map(decode_outcome::<R>)
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum TypedOutcome<T> {
    Success {
        value: T,
        completion: Completion,
    },
    Unsuccessful(Completion),
    DecodeFailed {
        error: String,
        completion: Completion,
    },
}

fn decode_outcome<R: TypedRequest>(completion: Completion) -> TypedOutcome<R::Output> {
    match &completion.body {
        Some(body) if is_result_ok(body) => match result_value(body) {
            Some(value) => match R::decode(value) {
                Ok(value) => TypedOutcome::Success { value, completion },
                Err(error) => TypedOutcome::DecodeFailed { error, completion },
            },
            None => TypedOutcome::DecodeFailed {
                error: "ok result carries no `value`".into(),
                completion,
            },
        },
        _ => TypedOutcome::Unsuccessful(completion),
    }
}

pub fn ask_typed<R: TypedRequest>(
    submit: impl FnOnce(&'static str, Value) -> Result<Pending>,
    input: R::Input,
) -> Result<TypedPending<R>> {
    submit(R::TOPIC, R::encode(input)).map(|pending| TypedPending {
        pending,
        _contract: core::marker::PhantomData,
    })
}
