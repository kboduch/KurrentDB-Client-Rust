use kurrentdb_macros::options;

options! {
    #[derive(Clone, Default)]
    /// Options of the append-records command.
    pub struct AppendRecordsOptions {}
}
