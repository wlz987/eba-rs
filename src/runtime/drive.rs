use super::Runtime;
use crate::errors::Result;
use crate::prelude::*;
use crate::time::Schedule;

pub struct Drive {
    runtime: Runtime,
    wake: Rc<crate::time::Wake>,
    closed: bool,
}
impl Drive {
    pub fn new(runtime: Runtime) -> Self {
        Self {
            runtime,
            wake: Rc::new(crate::time::Wake::new()),
            closed: false,
        }
    }
    pub fn runtime(&self) -> &Runtime {
        &self.runtime
    }
    pub fn kick(&self) {
        self.wake.fire();
    }
    pub fn wake(&self) -> &Rc<crate::time::Wake> {
        &self.wake
    }
    pub fn running(&self) -> bool {
        !self.closed
    }
    pub fn is_closed(&self) -> bool {
        self.closed
    }
    pub fn close(&mut self) {
        self.closed = true;
    }
    pub fn tick(&mut self) -> Result<Schedule> {
        if self.closed {
            return Ok(self.runtime.schedule());
        }
        self.runtime.advance()?;
        Ok(self.runtime.schedule())
    }
}
