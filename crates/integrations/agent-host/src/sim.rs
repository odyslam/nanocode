use std::sync::atomic::{AtomicU8, Ordering};

#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Mutation {
    None,
    CellJournalKeepsHead,
    DroppedMarkerOrdered,
    AcpAllowsPreInitRequest,
    AcpReplaysInterruptedOnLoad,
    AcpDropsCancelledStopReason,
    AcpDropsUnknownSessionCode,
    AcpSharesGateFactsAcrossHosts,
    AcpAdvertisesFixedModelMutable,
    AcpExposesNestedCodeCell,
    AcpDropsCommandTerminalMeta,
    AcpShowsFailedPatchDiff,
    AcpMarksNonZeroExitCompleted,
}

static MUTATION: AtomicU8 = AtomicU8::new(Mutation::None as u8);

pub fn mutate(mutation: Mutation) {
    MUTATION.store(mutation as u8, Ordering::SeqCst);
}

#[must_use]
pub fn mutated(mutation: Mutation) -> bool {
    MUTATION.load(Ordering::Relaxed) == mutation as u8
}
