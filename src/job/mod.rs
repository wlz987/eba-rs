pub(crate) const DEFAULT_QUEUE_LIMIT: usize = 512;
pub(crate) const DEFAULT_ACTIVE_LIMIT: usize = 256;
pub(crate) const DEFAULT_WORK_BUDGET: usize = 64;
pub(crate) const DEFAULT_MAILBOX_LIMIT: usize = 512;
pub(crate) const DEFAULT_RECORD_CAPACITY: usize = 64;
pub mod core;
pub mod effect;
#[allow(clippy::module_inception)]
pub mod job;
pub mod lease;
pub mod lease_registry;
pub mod mailbox;
pub use core::{Core, HostState};
pub use effect::{Effect, Intent};
pub use job::{
    Call, Caller, CompletionSlot, Context, FinishJob, HostOptions, Job, JobFactory, JobHooks,
    JobHost, JobState, Lifecycle, WaitCondition,
};
pub use lease::{Lease, LeaseOptions};
pub use lease_registry::LeaseRegistry;
pub use mailbox::{Mailbox, Step};
