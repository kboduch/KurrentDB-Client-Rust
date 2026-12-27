use kurrentdb_macros::options;

options! {
    #[derive(Clone, Default)]
    /// Options of the multi-stream append command.
    pub struct MultiStreamAppendOptions {}
}
