use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use nanocode_code_mode::{
    CodeModeToolset, ToolContext, ToolOutput,
    code_mode::{
        CELL_JOURNAL_DROPPED, CELL_JOURNAL_VERSION, CellJournal, CellJournalHeader,
        CellJournalSink, CellJournalUpdate, CellJournals, CodeModeRuntime, JournalEntry,
        JournaledCall, JournaledCallState, LocalCells,
    },
    contract::{CellGate, ToolCallFuture},
    embedded::{CodeModeExecution, CodeModeHost, HostFuture, OwnedToolContext},
};
use nanocode_code_mode_engine::JOURNAL_LIMIT_BYTES;
use nanocode_gatelog::MemoryGates;
use nanocode_gates::cells::GateCells;
use nanocode_sync::{Atom, watch};
use serde_json::{Value, json};

use super::{
    Clock, NullObserver, OBSERVER_SPINS_MAX, OBSERVER_YIELD_MS, cell_context, gate_journals, spin,
};

const READ: &str = "r";
const EXTERNAL: &str = "x";
const DOWN: &str = "the journal store is down";
const CLOSED: &str = "the gate is closed";
const REFUSED: &str = "recorded durably";
const UNKNOWN: &str = "outcome is unknown";
const RANDOM_QUOTA_BYTES: usize = 65_536;
const WAIT_MS: u64 = 60_000;
const SETTLE: Duration = Duration::from_millis(5);
const SCRIPT: &str = "await tools.x({}); text('done');";
const TRY_EXTERNAL: &str = "let r; try { r = await tools.x({}); } \
    catch (error) { r = 'threw ' + error; } text('x: ' + JSON.stringify(r));";
const RETRIED: &str = "await tools.x({}); try { await tools.x({}); } catch (error) {} \
    await tools.r({}); try { await tools.x({}); } catch (error) {} \
    await tools.r({}); text('done');";
const FINAL: &str = "const r = await tools.x({}); text('final:' + JSON.stringify(r));";
const OVERFLOWS: [fn(u64, &Clock) -> Result<(), String>; 3] =
    [overflow_unsaved, overflow_waited, overflow_down];

type Spawned = Vec<nanocode_platform::HostFuture>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    Updates,
    All,
}

#[derive(Debug, PartialEq, Eq)]
enum Recovery {
    Unknown,
    Unsent,
    Found,
    Failed,
}

struct Faulty {
    inner: Arc<GateCells>,
    fault: Arc<Atom<Fault>>,
    saves: Arc<AtomicU64>,
}

impl CellJournalSink for Faulty {
    fn save(&self, update: CellJournalUpdate) -> HostFuture<'static, Result<(), String>> {
        let rejected = match self.fault.read(|fault| *fault) {
            Fault::None => false,
            Fault::Updates => update.header.is_none(),
            Fault::All => true,
        };
        if rejected {
            return Box::pin(async { Err(DOWN.to_owned()) });
        }
        self.saves.fetch_add(1, Ordering::SeqCst);
        self.inner.save(update)
    }

    fn forget(&self, session_id: &str, cell_id: u64) -> HostFuture<'static, ()> {
        self.inner.forget(session_id, cell_id)
    }

    fn load(&self, session_id: &str) -> HostFuture<'static, Result<Vec<CellJournal>, String>> {
        self.inner.load(session_id)
    }
}

#[derive(Default)]
struct Forgets {
    held: AtomicU64,
    done: AtomicU64,
}

struct HeldForgets {
    inner: Arc<GateCells>,
    forgets: Arc<Forgets>,
    release: watch::Sender<bool>,
}

impl CellJournalSink for HeldForgets {
    fn save(&self, update: CellJournalUpdate) -> HostFuture<'static, Result<(), String>> {
        self.inner.save(update)
    }

    fn forget(&self, session_id: &str, cell_id: u64) -> HostFuture<'static, ()> {
        self.forgets.held.fetch_add(1, Ordering::SeqCst);
        let inner = Arc::clone(&self.inner);
        let forgets = Arc::clone(&self.forgets);
        let mut released = self.release.subscribe();
        let session_id = session_id.to_owned();
        Box::pin(async move {
            let _ = released.wait_for(|released| *released).await;
            inner.forget(&session_id, cell_id).await;
            forgets.done.fetch_add(1, Ordering::SeqCst);
        })
    }

    fn load(&self, session_id: &str) -> HostFuture<'static, Result<Vec<CellJournal>, String>> {
        self.inner.load(session_id)
    }
}

struct HeldLoads {
    inner: Arc<GateCells>,
    loads: Arc<AtomicU64>,
    release: watch::Sender<bool>,
}

impl CellJournalSink for HeldLoads {
    fn save(&self, update: CellJournalUpdate) -> HostFuture<'static, Result<(), String>> {
        self.inner.save(update)
    }

    fn forget(&self, session_id: &str, cell_id: u64) -> HostFuture<'static, ()> {
        self.inner.forget(session_id, cell_id)
    }

    fn load(&self, session_id: &str) -> HostFuture<'static, Result<Vec<CellJournal>, String>> {
        let loading = self.inner.load(session_id);
        let loads = Arc::clone(&self.loads);
        let mut released = self.release.subscribe();
        Box::pin(async move {
            let loaded = loading.await;
            loads.fetch_add(1, Ordering::SeqCst);
            let _ = released.wait_for(|released| *released).await;
            loaded
        })
    }
}

struct WriteOnly;

impl CellJournalSink for WriteOnly {
    fn save(&self, _update: CellJournalUpdate) -> HostFuture<'static, Result<(), String>> {
        Box::pin(async { Ok(()) })
    }

    fn forget(&self, _session_id: &str, _cell_id: u64) -> HostFuture<'static, ()> {
        Box::pin(async {})
    }
}

#[derive(Default)]
struct Gate {
    closed: AtomicBool,
    passed: AtomicBool,
}

impl CellGate for Gate {
    fn needs_row(&self, tool: &str) -> bool {
        tool == EXTERNAL
    }

    fn gated(&self) -> bool {
        self.passed.load(Ordering::SeqCst)
    }

    fn gate(&self) -> ToolCallFuture<'_, Result<(), String>> {
        Box::pin(async move {
            if self.closed.load(Ordering::SeqCst) {
                return Err(CLOSED.to_owned());
            }
            self.passed.store(true, Ordering::SeqCst);
            Ok(())
        })
    }
}

struct HeldCall {
    tool: &'static str,
    from: u64,
    release: watch::Sender<bool>,
}

struct Calls {
    externals: AtomicU64,
    reads: AtomicU64,
    fault: Arc<Atom<Fault>>,
    on_external: Option<Fault>,
    on_read: Option<Fault>,
    opens: Option<Arc<Gate>>,
    held: Option<HeldCall>,
}

impl Calls {
    fn new(fault: &Arc<Atom<Fault>>) -> Self {
        Self {
            externals: AtomicU64::new(0),
            reads: AtomicU64::new(0),
            fault: Arc::clone(fault),
            on_external: None,
            on_read: None,
            opens: None,
            held: None,
        }
    }

    fn externals(&self) -> u64 {
        self.externals.load(Ordering::SeqCst)
    }

    fn reads(&self) -> u64 {
        self.reads.load(Ordering::SeqCst)
    }
}

struct Pair(Arc<Calls>);

fn metadata() -> Vec<Value> {
    [READ, EXTERNAL]
        .map(|name| json!({ "kind": "function", "name": name, "tool_name": name }))
        .to_vec()
}

impl CodeModeToolset for Pair {
    fn nested_tool_metadata(&self) -> Vec<Value> {
        metadata()
    }

    fn execute_nested<'a>(
        &'a self,
        name: &'a str,
        _input: Value,
        _context: ToolContext<'a>,
    ) -> HostFuture<'a, ToolOutput> {
        let calls = &self.0;
        let (count, fault) = if name == EXTERNAL {
            (&calls.externals, calls.on_external)
        } else {
            (&calls.reads, calls.on_read)
        };
        let call = count.fetch_add(1, Ordering::SeqCst) + 1;
        if let Some(fault) = fault {
            calls.fault.set(fault);
        }
        if let Some(gate) = calls.opens.as_ref().filter(|_| name == READ) {
            gate.closed.store(false, Ordering::SeqCst);
        }
        let held = calls
            .held
            .as_ref()
            .filter(|held| name == held.tool && call >= held.from)
            .map(|held| held.release.subscribe());
        Box::pin(async move {
            if let Some(mut held) = held {
                let _ = held.wait_for(|released| *released).await;
            }
            ToolOutput::text("ran")
        })
    }
}

struct Opened {
    runtime: CodeModeRuntime,
    fault: Arc<Atom<Fault>>,
    saves: Arc<AtomicU64>,
}

struct Restart {
    answer: Option<String>,
    journal: String,
    saves: u64,
}

fn runtime(journals: &CellJournals) -> CodeModeRuntime {
    let mut runtime = CodeModeRuntime::new_with_turn(Arc::new(AtomicU64::new(1)));
    runtime.set_journals(journals.clone());
    runtime
}

fn shared(journals: &CellJournals) -> Opened {
    Opened {
        runtime: runtime(journals),
        fault: Arc::new(Atom::new(Fault::None)),
        saves: Arc::new(AtomicU64::new(0)),
    }
}

fn opened(store: &Arc<MemoryGates>, fault: Fault) -> Opened {
    let fault = Arc::new(Atom::new(fault));
    let saves = Arc::new(AtomicU64::new(0));
    let journals = CellJournals::with_sink(Arc::new(Faulty {
        inner: gate_journals(store),
        fault: Arc::clone(&fault),
        saves: Arc::clone(&saves),
    }));
    Opened {
        runtime: runtime(&journals),
        fault,
        saves,
    }
}

fn reopened(store: &Arc<MemoryGates>) -> LocalCells {
    LocalCells::new().journals(CellJournals::with_sink(gate_journals(store)))
}

fn crash(opened: Opened, spawned: &mut Spawned) {
    drop(opened);
    spawned.clear();
    drop(crate::host::spawned());
}

fn gated_by(context: OwnedToolContext, gate: &Arc<Gate>) -> OwnedToolContext {
    context.with_cell_gate(Some(Arc::clone(gate) as Arc<dyn CellGate>))
}

fn gated(context: OwnedToolContext) -> OwnedToolContext {
    gated_by(context, &Arc::new(Gate::default()))
}

fn yielding() -> String {
    format!("// @exec: {{\"yield_time_ms\": {OBSERVER_YIELD_MS}}}\n")
}

fn waiting(yield_ms: u64) -> String {
    format!("{{\"cell_id\": \"1\", \"yield_time_ms\": {yield_ms}}}")
}

fn fill() -> String {
    let reads = JOURNAL_LIMIT_BYTES / RANDOM_QUOTA_BYTES + 1;
    format!(
        "for (let i = 0; i < {reads}; i += 1) \
         crypto.getRandomValues(new Uint8Array({RANDOM_QUOTA_BYTES})); "
    )
}

fn update(session: &str, origin: &str, version: u32, script: &str) -> CellJournalUpdate {
    CellJournalUpdate {
        session_id: session.to_owned(),
        cell_id: 1,
        seq: 0,
        header: Some(CellJournalHeader {
            version,
            origin_call_id: origin.to_owned(),
            script: script.to_owned(),
            tools: Arc::from(metadata()),
            stored: BTreeMap::new(),
            started_at_ms: None,
            prelude: false,
            yield_time_ms: WAIT_MS,
            max_output_tokens: None,
        }),
        entries_from: 0,
        entries: Vec::new(),
        calls: Vec::new(),
        observer_call_id: None,
        observer_yield_ms: None,
        observer_since_ms: None,
        content_returned: 0,
        finished: false,
    }
}

fn collected() -> Spawned {
    crate::host::spawned()
        .into_iter()
        .map(|(future, _)| future)
        .collect()
}

fn settle(spawned: &mut Spawned, clock: &Clock) -> Result<(), String> {
    let mut settled = std::pin::pin!(nanocode_platform::sleep(SETTLE));
    spin(&mut settled, spawned, clock)
        .ok_or_else(|| "dropped: the journal saves never settled".to_owned())
}

fn eventually<T>(
    spawned: &mut Spawned,
    clock: &Clock,
    mut check: impl FnMut(&mut Spawned) -> Result<T, String>,
) -> Result<T, String> {
    let mut checked = check(spawned);
    for _ in 0..OBSERVER_SPINS_MAX {
        if checked.is_ok() {
            break;
        }
        settle(spawned, clock)?;
        checked = check(spawned);
    }
    checked
}

fn spin_newest<T>(
    future: &mut Pin<&mut impl Future<Output = T>>,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Option<T> {
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..OBSERVER_SPINS_MAX {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return Some(value);
        }
        let mut polled = collected();
        polled.reverse();
        polled.append(spawned);
        polled.retain_mut(|future| future.as_mut().poll(&mut cx).is_pending());
        *spawned = polled;
        if !clock.advance_to_next() {
            std::thread::yield_now();
        }
    }
    None
}

fn drained(mut cleanup: Spawned, spawned: &mut Spawned, clock: &Clock) -> Result<(), String> {
    let mut cx = Context::from_waker(Waker::noop());
    let mut idle = std::pin::pin!(std::future::pending::<()>());
    spin_until(&mut idle, spawned, clock, || {
        cleanup.retain_mut(|future| future.as_mut().poll(&mut cx).is_pending());
        cleanup.is_empty()
    })
}

fn spin_until<T>(
    future: &mut Pin<&mut impl Future<Output = T>>,
    spawned: &mut Spawned,
    clock: &Clock,
    mut reached: impl FnMut() -> bool,
) -> Result<(), String> {
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..OBSERVER_SPINS_MAX {
        if reached() {
            return Ok(());
        }
        if future.as_mut().poll(&mut cx).is_ready() {
            return Err("dropped: a call returned before its scenario's next step".to_owned());
        }
        spawned.extend(collected());
        spawned.retain_mut(|future| future.as_mut().poll(&mut cx).is_pending());
        if reached() {
            return Ok(());
        }
        if !clock.advance_to_next() {
            std::thread::yield_now();
        }
    }
    Err("dropped: a scenario step was never reached".to_owned())
}

fn finish(
    opened: &Opened,
    (session, call): (&str, &str),
    mut execution: CodeModeExecution,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<CodeModeExecution, String> {
    let input = waiting(WAIT_MS);
    let context = cell_context(session, call);
    for _ in 0..OBSERVER_SPINS_MAX {
        if !execution.cell.as_ref().is_some_and(|cell| cell.running) {
            settle(spawned, clock)?;
            return Ok(execution);
        }
        std::thread::yield_now();
        let mut wait = std::pin::pin!(opened.runtime.wait(&input, context.as_context()));
        execution = spin(&mut wait, spawned, clock)
            .ok_or_else(|| "dropped: a wait on a running cell never returned".to_owned())?;
    }
    Err("dropped: a cell never finished".to_owned())
}

fn run(
    opened: &Opened,
    source: &str,
    calls: &Arc<Calls>,
    context: OwnedToolContext,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<CodeModeExecution, String> {
    let session = context.session_id.clone();
    let tools = Arc::new(Pair(Arc::clone(calls)));
    let execution = {
        let mut exec = std::pin::pin!(opened.runtime.execute(source, tools, context));
        spin(&mut exec, spawned, clock)
            .ok_or_else(|| "dropped: a cell's exec never returned".to_owned())?
    };
    let waiter = format!("{session}-finish");
    finish(opened, (&session, &waiter), execution, spawned, clock)
}

fn yielded(
    opened: &Opened,
    source: &str,
    calls: &Arc<Calls>,
    context: OwnedToolContext,
    parked: impl FnMut() -> bool,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<(), String> {
    let tools = Arc::new(Pair(Arc::clone(calls)));
    let execution = {
        let mut exec = std::pin::pin!(opened.runtime.execute(source, tools, context));
        spin(&mut exec, spawned, clock)
            .ok_or_else(|| "dropped: a held cell's exec never yielded".to_owned())?
    };
    if !execution.cell.is_some_and(|cell| cell.running) {
        return Err("dropped: a cell waiting on a held call finished".to_owned());
    }
    let mut idle = std::pin::pin!(std::future::pending::<()>());
    spin_until(&mut idle, spawned, clock, parked)
}

fn parked(
    opened: &Opened,
    source: &str,
    (session, call): (&str, &str),
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<(), String> {
    let calls = holding(opened);
    let context = cell_context(session, call);
    let reached = || calls.externals() >= 1;
    yielded(opened, source, &calls, context, reached, spawned, clock)
}

fn holding(opened: &Opened) -> Arc<Calls> {
    Arc::new(Calls {
        held: Some(HeldCall {
            tool: EXTERNAL,
            from: 1,
            release: watch::channel(false).0,
        }),
        ..Calls::new(&opened.fault)
    })
}

fn survived(
    opened: Opened,
    store: &Arc<MemoryGates>,
    (session, call): (&str, &str),
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<(), String> {
    let kept = stored(store, session, spawned, clock)?;
    let next = |journal: &CellJournal| {
        journal.cell_id == 2 && journal.origin_call_id == call && !journal.is_dropped()
    };
    if !matches!(&kept[..], [journal] if next(journal)) {
        return Err(format!(
            "the store holds {} journals of {session}, not the one of its second cell",
            kept.len()
        ));
    }
    crash(opened, spawned);
    let cells = reopened(store);
    match recover(&cells, (session, call), spawned, clock)? {
        Recovery::Found => Ok(()),
        other => Err(format!(
            "the second cell of {session} recovered as {other:?}"
        )),
    }
}

fn terminated(opened: &Opened, spawned: &mut Spawned, clock: &Clock) -> Result<(), String> {
    let control = opened.runtime.control();
    let mut ended = std::pin::pin!(control.terminate_turn(1, None));
    spin(&mut ended, spawned, clock)
        .ok_or_else(|| "dropped: terminating a yielded cell never finished".to_owned())
}

fn revived(
    opened: &Opened,
    calls: &Arc<Calls>,
    (session, call): (&str, &str),
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<Option<CodeModeExecution>, String> {
    let mut observer = NullObserver;
    let tools = Arc::new(Pair(Arc::clone(calls)));
    let context = cell_context(session, call);
    let mut recovering = std::pin::pin!(opened.runtime.recover_with_updates(
        tools,
        context,
        &mut observer
    ));
    spin(&mut recovering, spawned, clock)
        .ok_or_else(|| format!("dropped: recovering {call} never finished"))
}

fn seeded(
    store: &Arc<MemoryGates>,
    update: CellJournalUpdate,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<(), String> {
    let sink = gate_journals(store);
    let mut save = std::pin::pin!(sink.save(update));
    spin(&mut save, spawned, clock)
        .ok_or_else(|| "dropped: seeding a journal never finished".to_owned())?
}

fn attached(
    opened: &Opened,
    (session, call): (&str, &str),
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<(), String> {
    let saved = opened.saves.load(Ordering::SeqCst);
    let input = waiting(OBSERVER_YIELD_MS);
    let context = cell_context(session, call);
    let mut wait = std::pin::pin!(opened.runtime.wait(&input, context.as_context()));
    let execution = spin(&mut wait, spawned, clock)
        .ok_or_else(|| "dropped: a wait on a held cell never yielded".to_owned())?;
    let running = execution.cell.is_some_and(|cell| cell.running);
    if !running || opened.saves.load(Ordering::SeqCst) == saved {
        return Err(format!(
            "failed_save_forgets: the wait {call} whose observer save failed left no marker \
             (cell running: {running})"
        ));
    }
    Ok(())
}

fn waited(
    opened: &Opened,
    (session, call): (&str, &str),
    release: &watch::Sender<bool>,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<(), String> {
    let saved = opened.saves.load(Ordering::SeqCst);
    let input = waiting(WAIT_MS);
    let context = cell_context(session, call);
    let execution = {
        let mut wait = std::pin::pin!(opened.runtime.wait(&input, context.as_context()));
        let marked = || opened.saves.load(Ordering::SeqCst) > saved;
        spin_until(&mut wait, spawned, clock, marked)?;
        release.send_replace(true);
        spin(&mut wait, spawned, clock)
            .ok_or_else(|| "dropped: a wait on a released cell never returned".to_owned())?
    };
    finish(opened, (session, call), execution, spawned, clock).map(drop)
}

fn stored(
    store: &Arc<MemoryGates>,
    session: &str,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<Vec<CellJournal>, String> {
    let sink = gate_journals(store);
    let mut load = std::pin::pin!(sink.load(session));
    spin(&mut load, spawned, clock)
        .ok_or_else(|| "dropped: a journals load never finished".to_owned())?
}

fn finished(
    store: &Arc<MemoryGates>,
    session: &str,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<String, String> {
    let kept = stored(store, session, spawned, clock)?;
    match &kept[..] {
        [journal] if journal.finished && !journal.is_dropped() => {
            serde_json::to_string(journal).map_err(|error| error.to_string())
        }
        _ => Err(format!(
            "dropped: the store holds {} journals of {session}, not one finished journal",
            kept.len()
        )),
    }
}

fn emptied(
    store: &Arc<MemoryGates>,
    session: &str,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<(), String> {
    match stored(store, session, spawned, clock)?.len() {
        0 => Ok(()),
        left => Err(format!(
            "dropped_kept: the next turn left {left} journals of {session} in the store"
        )),
    }
}

fn marker(
    store: &Arc<MemoryGates>,
    (session, origin): (&str, &str),
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<Option<String>, String> {
    let kept = stored(store, session, spawned, clock)?;
    let [journal] = &kept[..] else {
        return Err(format!(
            "dropped_marker: the store holds {} journals of {session}, not one marker",
            kept.len()
        ));
    };
    let empty = journal.script.is_empty() && journal.entries.is_empty() && journal.calls.is_empty();
    if journal.is_dropped() && journal.origin_call_id == origin && empty {
        return Ok(journal.observer_call_id.clone());
    }
    Err(format!(
        "dropped_marker: the journal of {} in the store has version {} and script {:?}",
        journal.origin_call_id, journal.version, journal.script
    ))
}

fn recover(
    cells: &LocalCells,
    (session, call): (&str, &str),
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<Recovery, String> {
    let context = cell_context(session, call);
    let mut recover = std::pin::pin!(cells.recover(context.as_context()));
    let recovered = spin(&mut recover, spawned, clock)
        .ok_or_else(|| format!("dropped: recovering {call} never finished"))?;
    Ok(match recovered {
        Ok(None) => Recovery::Unknown,
        Ok(Some(_)) => Recovery::Found,
        Err(error) if error.is_unsent() => Recovery::Unsent,
        Err(_) => Recovery::Failed,
    })
}

fn unknown(
    store: &Arc<MemoryGates>,
    session: &str,
    calls: &[&String],
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<LocalCells, String> {
    let cells = reopened(store);
    for call in calls {
        let recovery = recover(&cells, (session, call.as_str()), spawned, clock)?;
        if recovery != Recovery::Unknown {
            return Err(format!(
                "dropped_unknown: {call} of a cell whose journal was dropped recovered as \
                 {recovery:?}"
            ));
        }
    }
    Ok(cells)
}

fn purged(
    cells: &LocalCells,
    store: &Arc<MemoryGates>,
    session: &str,
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<(), String> {
    cells.begin_turn(session);
    eventually(spawned, clock, |spawned| {
        emptied(store, session, spawned, clock)
    })
}

fn unrecorded(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-unrecorded-{seed}");
    let origin = format!("{session}-exec");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::All);
    let calls = Arc::new(Calls::new(&first.fault));
    let mut spawned = Vec::new();
    let context = cell_context(&session, &origin);
    let execution = run(&first, TRY_EXTERNAL, &calls, context, &mut spawned, clock)?;
    let output = format!("{:?}", execution.output);
    let ran = calls.externals();
    if ran != 0 || !output.contains(REFUSED) {
        return Err(format!(
            "unrecorded_call_runs: a cell whose journal store is down ran its call {ran} times \
             and answered {output}"
        ));
    }
    crash(first, &mut spawned);
    let kept = stored(&store, &session, &mut spawned, clock)?.len();
    if kept != 0 {
        return Err(format!(
            "dropped: a cell that ran no call left {kept} journals"
        ));
    }
    let cells = reopened(&store);
    match recover(&cells, (&session, &origin), &mut spawned, clock)? {
        Recovery::Unsent => Ok(()),
        other => Err(format!(
            "dropped: a cell that ran no call recovered as {other:?}"
        )),
    }
}

fn ungated_read(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-ungated-{seed}");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::All);
    let calls = Arc::new(Calls::new(&first.fault));
    let mut spawned = Vec::new();
    let context = gated(cell_context(&session, &format!("{session}-exec")));
    let source = "const a = await tools.r({}); text('got ' + a);";
    let execution = run(&first, source, &calls, context, &mut spawned, clock)?;
    let reads = calls.reads();
    if !execution.success || reads != 1 {
        return Err(format!(
            "dropped: a read before its cell's gate ran {reads} times on a failing journal store"
        ));
    }
    Ok(())
}

fn row_free_read(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-row-free-{seed}");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let calls = Arc::new(Calls {
        on_external: Some(Fault::All),
        ..Calls::new(&first.fault)
    });
    let mut spawned = Vec::new();
    let context = gated(cell_context(&session, &format!("{session}-exec")));
    let source = format!("await tools.x({{}}); await tools.r({{}}); {TRY_EXTERNAL}");
    let execution = run(&first, &source, &calls, context, &mut spawned, clock)?;
    let output = format!("{:?}", execution.output);
    let (ran, reads) = (calls.externals(), calls.reads());
    if ran != 1 || reads != 1 || !output.contains(REFUSED) {
        return Err(format!(
            "dropped: after its journal store failed, a gated cell ran {ran} external calls \
             and {reads} reads and answered {output}"
        ));
    }
    Ok(())
}

fn running_recovery(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-running-{seed}");
    let origin = format!("{session}-exec");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let calls = Arc::new(Calls {
        held: Some(HeldCall {
            tool: EXTERNAL,
            from: 1,
            release: watch::channel(false).0,
        }),
        ..Calls::new(&first.fault)
    });
    let mut spawned = Vec::new();
    let source = format!("{}{TRY_EXTERNAL}", yielding());
    let context = cell_context(&session, &origin);
    let parked = || calls.externals() >= 1;
    yielded(
        &first,
        &source,
        &calls,
        context,
        parked,
        &mut spawned,
        clock,
    )?;
    crash(first, &mut spawned);
    let second = opened(&store, Fault::All);
    let again = Arc::new(Calls::new(&second.fault));
    let recovered = revived(&second, &again, (&session, &origin), &mut spawned, clock)?
        .ok_or_else(|| "dropped: a journal with a running call was not recovered".to_owned())?;
    let execution = finish(&second, (&session, &origin), recovered, &mut spawned, clock)?;
    let output = format!("{:?}", execution.output);
    let ran = again.externals();
    if ran != 0 || !output.contains(UNKNOWN) || output.contains(REFUSED) {
        return Err(format!(
            "dropped: a running call recovered on a failing journal store ran {ran} times \
             and answered {output}"
        ));
    }
    Ok(())
}

fn failed_save(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-failed-{seed}");
    let origin = format!("{session}-exec");
    let (early, late) = (format!("{session}-wait-1"), format!("{session}-wait-2"));
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let release = watch::channel(false).0;
    let calls = Arc::new(Calls {
        held: Some(HeldCall {
            tool: EXTERNAL,
            from: 1,
            release: release.clone(),
        }),
        ..Calls::new(&first.fault)
    });
    let mut spawned = Vec::new();
    let source = format!("{}await tools.x({{}}); {TRY_EXTERNAL}", yielding());
    let context = cell_context(&session, &origin);
    let parked = || calls.externals() >= 1;
    yielded(
        &first,
        &source,
        &calls,
        context,
        parked,
        &mut spawned,
        clock,
    )?;
    first.fault.set(Fault::Updates);
    attached(&first, (&session, &early), &mut spawned, clock)?;
    waited(&first, (&session, &late), &release, &mut spawned, clock)?;
    let observer = marker(&store, (&session, &origin), &mut spawned, clock)?;
    let ran = calls.externals();
    if ran != 1 || observer.as_deref() != Some(late.as_str()) {
        return Err(format!(
            "failed_save_forgets: a cell whose journal save failed ran {ran} external calls \
             and its marker names observer {observer:?}"
        ));
    }
    crash(first, &mut spawned);
    let cells = unknown(&store, &session, &[&origin, &late], &mut spawned, clock)?;
    let ran = calls.externals();
    if ran != 1 {
        return Err(format!(
            "dropped_replayable: a dropped cell ran {ran} external calls across a restart"
        ));
    }
    purged(&cells, &store, &session, &mut spawned, clock)
}

fn overflow_unsaved(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-overflow-{seed}");
    let origin = format!("{session}-exec");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let gate = Arc::new(Gate {
        closed: AtomicBool::new(true),
        ..Gate::default()
    });
    let calls = Arc::new(Calls {
        opens: Some(Arc::clone(&gate)),
        ..Calls::new(&first.fault)
    });
    let mut spawned = Vec::new();
    let source = format!("{}await tools.r({{}}); {SCRIPT}", fill());
    let context = gated_by(cell_context(&session, &origin), &gate);
    let execution = run(&first, &source, &calls, context, &mut spawned, clock)?;
    let ran = calls.externals();
    if !execution.success || ran != 1 {
        return Err(format!(
            "overflow_forgets: a cell past its journal limit ran its call {ran} times"
        ));
    }
    marker(&store, (&session, &origin), &mut spawned, clock)?;
    crash(first, &mut spawned);
    unknown(&store, &session, &[&origin], &mut spawned, clock).map(drop)
}

fn overflow_waited(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-overflow-{seed}");
    let (origin, waiter) = (format!("{session}-exec"), format!("{session}-wait"));
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let release = watch::channel(false).0;
    let calls = Arc::new(Calls {
        held: Some(HeldCall {
            tool: EXTERNAL,
            from: 2,
            release: release.clone(),
        }),
        ..Calls::new(&first.fault)
    });
    let mut spawned = Vec::new();
    let source = format!("{}await tools.x({{}}); {}{SCRIPT}", yielding(), fill());
    let context = cell_context(&session, &origin);
    let parked = || calls.externals() >= 2;
    yielded(
        &first,
        &source,
        &calls,
        context,
        parked,
        &mut spawned,
        clock,
    )?;
    waited(&first, (&session, &waiter), &release, &mut spawned, clock)?;
    let observer = marker(&store, (&session, &origin), &mut spawned, clock)?;
    let ran = calls.externals();
    if ran != 2 || observer.as_deref() != Some(waiter.as_str()) {
        return Err(format!(
            "overflow_forgets: a waited cell past its journal limit ran {ran} external calls \
             and its marker names observer {observer:?}"
        ));
    }
    crash(first, &mut spawned);
    unknown(&store, &session, &[&origin, &waiter], &mut spawned, clock).map(drop)
}

fn overflow_down(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-overflow-{seed}");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::All);
    let calls = Arc::new(Calls::new(&first.fault));
    let mut spawned = Vec::new();
    let source = format!("{}{TRY_EXTERNAL}", fill());
    let context = cell_context(&session, &format!("{session}-exec"));
    let execution = run(&first, &source, &calls, context, &mut spawned, clock)?;
    let output = format!("{:?}", execution.output);
    let ran = calls.externals();
    let kept = stored(&store, &session, &mut spawned, clock)?.len();
    if ran != 0 || kept != 0 || !output.contains(REFUSED) {
        return Err(format!(
            "overflow_forgets: a cell past its journal limit on a failing store ran its call \
             {ran} times, left {kept} journals and answered {output}"
        ));
    }
    Ok(())
}

fn marker_retried(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-retried-{seed}");
    let origin = format!("{session}-exec");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let calls = Arc::new(Calls {
        on_external: Some(Fault::All),
        on_read: Some(Fault::None),
        held: Some(HeldCall {
            tool: READ,
            from: 2,
            release: watch::channel(false).0,
        }),
        ..Calls::new(&first.fault)
    });
    let mut spawned = Vec::new();
    let source = format!("{}{RETRIED}", yielding());
    let context = gated(cell_context(&session, &origin));
    let parked = || calls.reads() >= 2;
    yielded(
        &first,
        &source,
        &calls,
        context,
        parked,
        &mut spawned,
        clock,
    )?;
    let ran = calls.externals();
    if ran != 1 {
        return Err(format!(
            "unmarked_skips_marker: a cell whose marker was refused ran {ran} external calls"
        ));
    }
    marker(&store, (&session, &origin), &mut spawned, clock)
        .map_err(|error| format!("unmarked_skips_marker: {error}"))?;
    crash(first, &mut spawned);
    unknown(&store, &session, &[&origin], &mut spawned, clock)?;
    match calls.externals() {
        1 => Ok(()),
        ran => Err(format!(
            "unmarked_skips_marker: a dropped cell ran {ran} external calls across a restart"
        )),
    }
}

fn outage(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-outage-{seed}");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let calls = Arc::new(Calls {
        on_external: Some(Fault::All),
        ..Calls::new(&first.fault)
    });
    let mut spawned = Vec::new();
    let source = format!("await tools.x({{}}); {TRY_EXTERNAL}");
    let context = cell_context(&session, &format!("{session}-exec"));
    run(&first, &source, &calls, context, &mut spawned, clock)?;
    let ran = calls.externals();
    let kept = stored(&store, &session, &mut spawned, clock)?;
    let stale = matches!(&kept[..], [journal] if !journal.is_dropped() && !journal.finished);
    if ran != 1 || !stale {
        return Err(format!(
            "failed_save_forgets: a cell whose store stayed down ran {ran} external calls \
             and left {} journals, not its last saved one",
            kept.len()
        ));
    }
    first.runtime.control().begin_turn();
    eventually(&mut spawned, clock, |spawned| {
        emptied(&store, &session, spawned, clock)
    })
}

fn retired(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-retired-{seed}");
    let origin = format!("{session}-exec");
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let calls = Arc::new(Calls {
        held: Some(HeldCall {
            tool: EXTERNAL,
            from: 1,
            release: watch::channel(false).0,
        }),
        ..Calls::new(&first.fault)
    });
    let mut spawned = Vec::new();
    let source = format!("{}{SCRIPT}", yielding());
    let context = cell_context(&session, &origin);
    let parked = || calls.externals() >= 1;
    yielded(
        &first,
        &source,
        &calls,
        context,
        parked,
        &mut spawned,
        clock,
    )?;
    terminated(&first, &mut spawned, clock)?;
    eventually(&mut spawned, clock, |spawned| {
        marker(&store, (&session, &origin), spawned, clock)
    })
    .map_err(|error| format!("abandon_forgets_journal: {error}"))?;
    first.runtime.control().begin_turn();
    eventually(&mut spawned, clock, |spawned| {
        emptied(&store, &session, spawned, clock)
    })
}

fn diverged(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-diverged-{seed}");
    let origin = format!("{session}-exec");
    let store = Arc::new(MemoryGates::new());
    let mut spawned = Vec::new();
    let mismatched = CellJournalUpdate {
        entries: vec![JournalEntry::Random { value: 0.5 }],
        ..update(&session, &origin, CELL_JOURNAL_VERSION, SCRIPT)
    };
    seeded(&store, mismatched, &mut spawned, clock)?;
    let first = opened(&store, Fault::None);
    let calls = Arc::new(Calls::new(&first.fault));
    let resumed = revived(&first, &calls, (&session, &origin), &mut spawned, clock)?
        .is_some_and(|execution| execution.success);
    let ran = calls.externals();
    if resumed || ran != 0 {
        return Err(format!(
            "dropped: a journal that cannot match its script resumed ({resumed}) and ran \
             {ran} external calls"
        ));
    }
    eventually(&mut spawned, clock, |spawned| {
        marker(&store, (&session, &origin), spawned, clock)
    })
    .map_err(|error| format!("abandon_forgets_journal: {error}"))?;
    crash(first, &mut spawned);
    let cells = unknown(&store, &session, &[&origin], &mut spawned, clock)?;
    purged(&cells, &store, &session, &mut spawned, clock)
}

fn stopped(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-stopped-{seed}");
    let origin = format!("{session}-exec");
    let store = Arc::new(MemoryGates::new());
    let mut spawned = Vec::new();
    let ended = CellJournalUpdate {
        finished: true,
        ..update(&session, &origin, CELL_JOURNAL_VERSION, TRY_EXTERNAL)
    };
    seeded(&store, ended, &mut spawned, clock)?;
    let before = finished(&store, &session, &mut spawned, clock)?;
    let first = opened(&store, Fault::None);
    let calls = Arc::new(Calls::new(&first.fault));
    let recovered = revived(&first, &calls, (&session, &origin), &mut spawned, clock)?
        .ok_or_else(|| "dropped: a finished journal was not recovered".to_owned())?;
    let execution = finish(&first, (&session, &origin), recovered, &mut spawned, clock)?;
    let output = format!("{:?}", execution.output);
    let ran = calls.externals();
    let saves = first.saves.load(Ordering::SeqCst);
    let kept = finished(&store, &session, &mut spawned, clock)? == before;
    if ran != 0 || saves != 0 || !kept || !output.contains(REFUSED) {
        return Err(format!(
            "stopped_save_allows_call: a call past the end of a finished journal ran {ran} \
             times after {saves} saves (journal kept: {kept}) and answered {output}"
        ));
    }
    Ok(())
}

fn restarted(
    store: &Arc<MemoryGates>,
    (session, origin): (&str, &str),
    spawned: &mut Spawned,
    clock: &Clock,
) -> Result<Restart, String> {
    let next = opened(store, Fault::None);
    let calls = Arc::new(Calls::new(&next.fault));
    let recovered = {
        let mut observer = NullObserver;
        let tools = Arc::new(Pair(Arc::clone(&calls)));
        let context = cell_context(session, origin);
        let mut recovering = std::pin::pin!(next.runtime.recover_with_updates(
            tools,
            context,
            &mut observer
        ));
        spin_newest(&mut recovering, spawned, clock)
            .flatten()
            .ok_or_else(|| "dropped: a restart did not recover a cell's journal".to_owned())?
    };
    let execution = finish(&next, (session, origin), recovered, spawned, clock)?;
    let ran = calls.externals();
    if ran != 0 {
        return Err(format!(
            "dropped: a restart ran {ran} external calls of a recovered cell"
        ));
    }
    let journal = eventually(spawned, clock, |spawned| {
        finished(store, session, spawned, clock)
    })?;
    let output = format!("{:?}", execution.output);
    let restart = Restart {
        answer: output
            .split_once("final:")
            .map(|(_, answer)| answer.to_owned()),
        journal,
        saves: next.saves.load(Ordering::SeqCst),
    };
    crash(next, spawned);
    Ok(restart)
}

fn refinished(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-refinished-{seed}");
    let origin = format!("{session}-exec");
    let store = Arc::new(MemoryGates::new());
    let mut spawned = Vec::new();
    let answered = CellJournalUpdate {
        entries: vec![
            JournalEntry::Call {
                id: 1,
                name: EXTERNAL.to_owned(),
                input: json!({}),
                host: false,
            },
            JournalEntry::Result {
                id: 1,
                encoded: json!({ "ran": true }).to_string(),
                success: true,
            },
        ],
        ..update(&session, &origin, CELL_JOURNAL_VERSION, FINAL)
    };
    seeded(&store, answered, &mut spawned, clock)?;
    let once = restarted(&store, (&session, &origin), &mut spawned, clock)?;
    let twice = restarted(&store, (&session, &origin), &mut spawned, clock)?;
    let same = once.answer.is_some() && once.answer == twice.answer;
    let kept = once.journal == twice.journal;
    if !same || !kept || twice.saves != 0 {
        return Err(format!(
            "finished_advances_returned: a finished cell recovered again answered {:?} after \
             {:?}, saved {} times and kept its journal: {kept}",
            twice.answer, once.answer, twice.saves
        ));
    }
    Ok(())
}

fn late_drain(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-drain-{seed}");
    let (old, new) = (format!("{session}-exec-1"), format!("{session}-exec-2"));
    let store = Arc::new(MemoryGates::new());
    let first = opened(&store, Fault::None);
    let source = format!("{}{SCRIPT}", yielding());
    let mut spawned = Vec::new();
    parked(&first, &source, (&session, &old), &mut spawned, clock)?;
    terminated(&first, &mut spawned, clock)?;
    eventually(&mut spawned, clock, |spawned| {
        marker(&store, (&session, &old), spawned, clock)
    })?;
    spawned.extend(collected());
    first.runtime.control().begin_turn();
    let cleanup = collected();
    if cleanup.is_empty() {
        return Err("dropped: a turn after a retired cell started no cleanup".to_owned());
    }
    parked(&first, &source, (&session, &new), &mut spawned, clock)?;
    terminated(&first, &mut spawned, clock)?;
    eventually(&mut spawned, clock, |spawned| {
        stored(&store, &session, spawned, clock)?
            .iter()
            .any(|journal| journal.is_dropped() && journal.origin_call_id == new)
            .then_some(())
            .ok_or_else(|| "dropped: a terminated cell left no marker".to_owned())
    })?;
    drained(cleanup, &mut spawned, clock)?;
    marker(&store, (&session, &new), &mut spawned, clock)
        .map_err(|error| format!("begin_turn_drains_late: {error}"))?;
    crash(first, &mut spawned);
    unknown(&store, &session, &[&new], &mut spawned, clock).map(drop)
}

fn cancelled(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-cancelled-{seed}");
    let (old, new) = (format!("{session}-exec-1"), format!("{session}-exec-2"));
    let store = Arc::new(MemoryGates::new());
    let forgets = Arc::new(Forgets::default());
    let release = watch::channel(false).0;
    let journals = CellJournals::with_sink(Arc::new(HeldForgets {
        inner: gate_journals(&store),
        forgets: Arc::clone(&forgets),
        release: release.clone(),
    }));
    let source = format!("{}{SCRIPT}", yielding());
    let mut spawned = Vec::new();
    let first = shared(&journals);
    parked(&first, &source, (&session, &old), &mut spawned, clock)?;
    let control = first.runtime.control();
    {
        let mut ended = std::pin::pin!(control.terminate_all(None));
        spin(&mut ended, &mut spawned, clock)
            .ok_or_else(|| "dropped: cancelling a session never finished".to_owned())?;
    }
    control.begin_turn();
    let mut idle = std::pin::pin!(std::future::pending::<()>());
    let held = || forgets.held.load(Ordering::SeqCst) >= 1;
    spin_until(&mut idle, &mut spawned, clock, held)?;
    let second = shared(&journals);
    parked(&second, &source, (&session, &new), &mut spawned, clock)?;
    release.send_replace(true);
    let done = || forgets.done.load(Ordering::SeqCst) >= 1;
    spin_until(&mut idle, &mut spawned, clock, done)?;
    survived(second, &store, (&session, &new), &mut spawned, clock)
        .map_err(|error| format!("cancel_reuses_cell_id: {error}"))
}

fn concurrent_load(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-loading-{seed}");
    let (old, new) = (format!("{session}-exec-1"), format!("{session}-exec-2"));
    let store = Arc::new(MemoryGates::new());
    let mut spawned = Vec::new();
    let dropped = update(&session, &old, CELL_JOURNAL_DROPPED, "");
    seeded(&store, dropped, &mut spawned, clock)?;
    let loads = Arc::new(AtomicU64::new(0));
    let release = watch::channel(false).0;
    let first = shared(&CellJournals::with_sink(Arc::new(HeldLoads {
        inner: gate_journals(&store),
        loads: Arc::clone(&loads),
        release: release.clone(),
    })));
    let calls = holding(&first);
    let source = format!("{}{SCRIPT}", yielding());
    let admitted = {
        let mut observer = NullObserver;
        let tools = || Arc::new(Pair(Arc::clone(&calls)));
        let context = cell_context(&session, &old);
        let mut recovering = std::pin::pin!(first.runtime.recover_with_updates(
            tools(),
            context,
            &mut observer
        ));
        let held = || loads.load(Ordering::SeqCst) >= 1;
        spin_until(&mut recovering, &mut spawned, clock, held)?;
        let context = cell_context(&session, &new);
        let mut exec = std::pin::pin!(first.runtime.execute(&source, tools(), context));
        let mut cx = Context::from_waker(Waker::noop());
        let waited = exec.as_mut().poll(&mut cx).is_pending();
        release.send_replace(true);
        let recovered = spin(&mut recovering, &mut spawned, clock);
        let running = spin(&mut exec, &mut spawned, clock)
            .and_then(|execution| execution.cell)
            .is_some_and(|cell| cell.running);
        waited && matches!(recovered, Some(None)) && running
    };
    if !admitted {
        return Err("dropped: an exec beside a held journal load left no running cell".to_owned());
    }
    let mut idle = std::pin::pin!(std::future::pending::<()>());
    spin_until(&mut idle, &mut spawned, clock, || calls.externals() >= 1)?;
    spawned.extend(collected());
    first.runtime.control().begin_turn();
    drained(collected(), &mut spawned, clock)?;
    survived(first, &store, (&session, &new), &mut spawned, clock)
        .map_err(|error| format!("concurrent_load_skips_wait: {error}"))
}

fn folded(seed: u64) -> Result<(), String> {
    let session = format!("dropped-folded-{seed}");
    let origin = format!("{session}-exec");
    let (early, late) = (format!("{session}-wait-1"), format!("{session}-wait-2"));
    let marker = CellJournalUpdate {
        observer_call_id: Some(late.clone()),
        ..update(&session, &origin, CELL_JOURNAL_DROPPED, "")
    };
    let stale = CellJournalUpdate {
        seq: 1,
        header: None,
        entries: vec![JournalEntry::Random { value: 0.5 }],
        calls: vec![Arc::new(JournaledCall {
            id: 1,
            call_id: format!("{origin}/code-1"),
            name: EXTERNAL.to_owned(),
            input: json!({}),
            host: false,
            state: JournaledCallState::Running,
        })],
        observer_call_id: Some(early),
        finished: true,
        ..update(&session, &origin, CELL_JOURNAL_VERSION, SCRIPT)
    };
    let journal = CellJournal::fold([stale, marker])
        .ok_or_else(|| "dropped_folds_suffix: a dropped marker did not fold".to_owned())?;
    let observer = journal.observer_call_id.as_deref();
    let bare = journal.entries.is_empty() && journal.calls.is_empty() && !journal.finished;
    if journal.is_dropped() && observer == Some(late.as_str()) && bare {
        return Ok(());
    }
    Err(format!(
        "dropped_folds_suffix: a marker folded with a stale update names observer {observer:?}, \
         holds {} entries and {} calls, finished {}",
        journal.entries.len(),
        journal.calls.len(),
        journal.finished
    ))
}

fn write_only(seed: u64, clock: &Clock) -> Result<(), String> {
    let session = format!("dropped-write-only-{seed}");
    if super::block(WriteOnly.load(&session)).is_ok() {
        return Err("write_only_sink_claims_empty: a write-only sink listed journals".to_owned());
    }
    let cells = LocalCells::new().journals(CellJournals::with_sink(Arc::new(WriteOnly)));
    let mut spawned = Vec::new();
    match recover(&cells, (&session, "unlisted"), &mut spawned, clock)? {
        Recovery::Unknown => Ok(()),
        other => Err(format!(
            "write_only_sink_claims_empty: a sink that cannot list journals recovered a call \
             as {other:?}"
        )),
    }
}

pub(super) fn dropped(seed: u64, clock: &Clock) -> Result<(), String> {
    let overflow = usize::try_from(seed % OVERFLOWS.len() as u64).expect("an index fits in usize");
    folded(seed)?;
    unrecorded(seed, clock)?;
    ungated_read(seed, clock)?;
    row_free_read(seed, clock)?;
    running_recovery(seed, clock)?;
    failed_save(seed, clock)?;
    OVERFLOWS[overflow](seed, clock)?;
    marker_retried(seed, clock)?;
    outage(seed, clock)?;
    retired(seed, clock)?;
    diverged(seed, clock)?;
    stopped(seed, clock)?;
    refinished(seed, clock)?;
    late_drain(seed, clock)?;
    cancelled(seed, clock)?;
    concurrent_load(seed, clock)?;
    write_only(seed, clock)
}
