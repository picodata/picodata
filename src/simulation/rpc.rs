use crate::instance::InstanceName;
use crate::proc_name;
use crate::resharder;
use crate::rpc::sharding::proc_resharding_confirm_active;
use crate::rpc::sharding::proc_resharding_confirm_no_read_refs;
use crate::simulation::fiber::PretendFiber;
use crate::simulation::instance::PretendInstance;
use crate::traft::network::prepare_request;
use crate::traft::network::Request;
use crate::Result;
use ::tarantool::fiber;
use ::tarantool::fiber::r#async::oneshot;
use ::tarantool::fiber::FiberId;
use ::tarantool::tuple::Tuple;
use std::cell::Cell;
use std::future::Future;
use std::rc::Rc;
use std::time::Duration;
use tarantool::tuple::Decode;
use tarantool::tuple::ToTupleBuffer;

////////////////////////////////////////////////////////////////////////////////
// types
////////////////////////////////////////////////////////////////////////////////

/// One entry in an instance's RPC inbox.
pub struct RpcRequest {
    pub request: Request,
    /// Diagnostics only (who sent this), like the fields inside it — the
    /// handler drops it along with the request.
    pub _sender: RpcSender,
}

/// Who sent an [`RpcRequest`] — by name, never by reference: it travels into
/// the target's inbox, and an instance must not end up holding another
/// instance's (or fiber's) internals. Diagnostics only.
pub struct RpcSender {
    pub _instance: InstanceName,
    pub _fiber: Option<FiberId>,
}

impl RpcSender {
    pub fn new(sender: &PretendInstance) -> Self {
        Self {
            _instance: sender.name.clone(),
            _fiber: sender.current_fiber_id.get(),
        }
    }
}

pub type RpcResponseArrived = Rc<Cell<bool>>;

/// What became of one RPC message the scheduler took off an inbox — the only
/// fault an RPC channel may get besides duplication (the two replication
/// streams get neither, see [`ShardedWal`](crate::simulation::sharded_wal::ShardedWal)
/// and [`PretendRaftLog`](crate::simulation::raft::PretendRaftLog)).
///
/// The loss modelled here is of the *request*, which is the case nothing else
/// covers: the handler never runs, so none of its side effects happen. Losing
/// the *response* after the handler ran is already reachable — that's a
/// [`WaitOutcome::Timeout`](crate::simulation::fiber::WaitOutcome::Timeout) on the sender's `WaitRpcResponse`, which leaves the
/// handler running and its effects applied. The sender is told the same thing
/// in both cases, on purpose: distinguishing them is exactly what a real
/// client can't do.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RpcDelivery {
    Delivered,
    Dropped,
}

////////////////////////////////////////////////////////////////////////////////
// do_rpc
////////////////////////////////////////////////////////////////////////////////

pub fn do_rpc<R>(
    instance: &PretendInstance,
    target: &InstanceName,
    proc_name: &'static str,
    request: &R,
    timeout: Duration,
) -> impl Future<Output = Result<R::Response>> + use<R>
where
    R: crate::rpc::RequestArgs,
{
    let (tx, rx) = oneshot::channel();
    // Registered in the wait registry below, so the scheduler can see when
    // this particular response has arrived — see [`RpcResponseArrived`].
    let arrived: RpcResponseArrived = Rc::new(Cell::new(false));
    let on_response = {
        let arrived = arrived.clone();
        move |res| {
            _ = tx.send(res);
            arrived.set(true);
        }
    };

    // Whether the request actually landed in the target's inbox — or the
    // shutdown error, if the simulation was being torn down. Sending is
    // eager (the request lands in the inbox when `do_rpc` is called, not
    // when its future is first polled — the `ConfirmNoReadRefs` fan-out
    // sends to every peer and only then awaits them), but this method
    // hands back a future rather than a `Result`, so an error caught here
    // is carried into that future and `?`d there.
    let mut sent: Result<bool> = Ok(false);

    if let Some(request) = prepare_request(proc_name, request, timeout, on_response) {
        let rpc_request = RpcRequest {
            request,
            _sender: RpcSender::new(instance),
        };
        sent = instance.cluster().map(|cluster| {
            cluster
                .instance(target)
                .rpc_inbox
                .borrow_mut()
                .push_back(rpc_request);
            true
        });
    } else {
        // The error went into the `on_response` callback, so it comes back
        // out of the `rx` channel below.
    }

    let fiber = instance.current_fiber();
    async move {
        if sent? {
            // Park until the response is available, or the wait times out.
            fiber?.wait_for_rpc_response(&arrived, timeout)?;
        }

        rx.await.unwrap()
    }
}

////////////////////////////////////////////////////////////////////////////////
// spawn_rpc_handler
////////////////////////////////////////////////////////////////////////////////

/// Spawns the fiber which handles one delivered RPC — production's
/// fiber-per-request, and the reason an instance has more fibers than its
/// runner. It parks on the same registry as every other fiber, so the
/// scheduler drives it exactly the same way, and it answers through the
/// request's own callback, which is what the sender is parked on (see
/// [`RpcResponseArrived`]).
pub fn spawn_rpc_handler(instance: &Rc<PretendInstance>, rpc_request: RpcRequest) -> FiberId {
    let proc_name = rpc_request.request.proc;
    let fiber = Rc::new(PretendFiber::new(instance, proc_name));
    instance.register_fiber(fiber.clone());

    let platform = instance.clone();
    let fiber_copy = fiber.clone();
    let join_handle = fiber::Builder::new()
        .name(fiber.id.to_string())
        .func_async(async move {
            // The real handler, against this instance's own `Platform`: every
            // yielding operation inside it parks the fiber, handing control
            // back to the scheduler.
            let res = run_pretend_rpc_handler(&platform, &rpc_request.request);

            rpc_request.request.on_result.handle(res);

            // A handler fiber's last park (if it had one) was genuinely its
            // last — unlike a loop fiber, which loops forever. Saying so is
            // what lets `run_to_next_park` see it as done.
            fiber.set_finished();
        })
        .start()
        .expect("starting a fiber shouldn't fail");
    fiber_copy.set_join_handle(join_handle);
    fiber_copy.id.id
}

////////////////////////////////////////////////////////////////////////////////
// run_pretend_rpc_handler
////////////////////////////////////////////////////////////////////////////////

/// Dispatches one delivered request to the production handler it names, with
/// `platform` in place of the real instance — the receiving half of
/// [`Platform::do_rpc`](crate::simulation::platform::Platform::do_rpc), and the reason the simulation exercises the
/// real `proc_*_impl` bodies rather than a model of them.
fn run_pretend_rpc_handler(platform: &PretendInstance, rpc_request: &Request) -> Result<Tuple> {
    // The simulated procedures take arguments encoded in advance, so this
    // only takes them out of `RequestArgs::Buffer`.
    let args = rpc_request.args.to_tuple_buffer()?;
    macro_rules! do_rpc_handler {
        ($( $proc_name:path => $proc_impl:path, )*) => {
            $(
                // TODO: theoretically we could support this type of thing
                // automatically for all procs defined with the
                // `#[tarantool::proc]` attribute. $proc_name is just an
                // `extern "C" fn` which takes `FunctionCtx` and
                // `FunctionArgs`. `FunctionArgs` is basically a slice of
                // bytes, and `FunctionCtx` is a wrapper around `struct port`,
                // which we now know how to construct. So it's possible to make
                // a function which accepts the fn pointer and arbitrary
                // `impl Encode` data, and does the necessary dirty work to
                // call the proc and extract the returned value from the port.
                if rpc_request.proc == proc_name!($proc_name) {
                    let req = Decode::decode(args.as_ref())?;
                    let res = $proc_impl(platform, &req)?;
                    // Note the 1-tuple: iproto wraps a stored procedure's
                    // return value into a single-element array, which is
                    // exactly what the caller's `decode_iproto_return_value`
                    // (see `prepare_request`) unwraps on the way back.
                    return Tuple::new(&(res,)).map_err(Into::into);
                }
            )*
        }
    }

    do_rpc_handler! {
        proc_resharding_confirm_active => resharder::receiver::proc_resharding_confirm_active_impl,
        proc_resharding_confirm_no_read_refs => resharder::receiver::proc_resharding_confirm_no_read_refs_impl,
    }

    unreachable!("unexpected RPC {}, {:?}", rpc_request.proc, args);
}
