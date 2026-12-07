use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{future::Future, time::Duration};

use tarantool::{fiber, proc, time::Instant};

const N_ITERS: usize = 10_000;
const PREHEAT_ITERS: usize = 1_000;

/// Allocations and reallocations made by this library.
static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

struct CountingAllocator;

unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        ALLOCATIONS.fetch_add(1, Ordering::Relaxed);
        System.realloc(ptr, layout, new_size)
    }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

#[proc]
fn l_n_iters() -> usize {
    N_ITERS
}

mod iproto_clients {
    use super::{harness_iter, harness_iter_async, print_stats};
    use tarantool::test::util::listen_port;
    use tarantool::{
        fiber,
        net_box::{Conn, ConnOptions, Options},
        network::client::{AsClient as _, Client},
        proc,
    };

    #[proc]
    fn bench_network_client() {
        let client = fiber::block_on(Client::connect("localhost", listen_port())).unwrap();
        let samples = harness_iter_async(|| async {
            client.call("test_stored_proc", &(1, 2)).await.unwrap();
        });
        print_stats("network_client", samples);
    }

    #[proc]
    fn bench_netbox() {
        let conn = Conn::new(
            ("localhost", listen_port()),
            ConnOptions {
                ..ConnOptions::default()
            },
            None,
        )
        .unwrap();
        conn.wait_connected(None).unwrap();
        let samples = harness_iter(|| {
            conn.call("test_stored_proc", &(1, 2), &Options::default())
                .unwrap();
        });
        print_stats("netbox", samples);
    }
}

mod iproto_protocol {
    //! The send path of the iproto client without the socket: a round encodes
    //! a batch of CALL requests and hands them over to the sender, as
    //! `network::client` does before a write.
    use super::{harness_iter, print_allocations, print_stats};
    use std::io::Cursor;
    use tarantool::network::protocol::{api::Call, Protocol};
    use tarantool::proc;
    use tarantool::tuple::TupleBuffer;

    /// Requests per write, about as many as a pipelined SQL dispatch has.
    const BATCH: usize = 8;

    /// A greeting without auth, so that the protocol is ready after it.
    fn greeting() -> Vec<u8> {
        let mut greeting = vec![b' '; 128];
        greeting[64..108].fill(b'A'); // base64 salt
        greeting
    }

    fn bench_send(name: &str, args_len: usize) {
        let mut protocol = Protocol::new();
        protocol
            .process_incoming(&mut Cursor::new(greeting()))
            .unwrap();
        assert!(protocol.is_ready());

        // `[bin]` of `args_len` bytes, like the arguments of an SQL request.
        let mut args = vec![0x91, 0xc6];
        args.extend_from_slice(&(args_len as u32 - 6).to_be_bytes());
        args.resize(args_len, 0xab);
        let args = TupleBuffer::try_from_vec(args).unwrap();
        let call = Call {
            fn_name: ".proc_sql_execute",
            args: &args,
        };

        let mut data = Vec::new();
        let mut round = || {
            for _ in 0..BATCH {
                protocol.send_request(&call).unwrap();
            }
            protocol.swap_outgoing_data(&mut data);
            std::hint::black_box(&data);
        };
        let samples = harness_iter(&mut round);
        print_stats(name, samples);
        print_allocations(name, round);
    }

    #[proc]
    fn bench_protocol_send_300b() {
        bench_send("protocol_send_300b_x8", 300);
    }

    #[proc]
    fn bench_protocol_send_64kb() {
        bench_send("protocol_send_64kb_x8", 64 * 1024);
    }
}

mod msgpack_serialization {
    use super::{harness_iter, print_stats};
    use serde::{Deserialize, Serialize};
    use tarantool::msgpack::*;
    use tarantool::proc;

    const HEIGHT: usize = 5;
    const DEGREE: usize = 4;

    #[derive(Encode, Decode, Serialize, Deserialize)]
    enum Foo {
        Bar(usize),
        Baz(usize),
        None,
    }

    #[derive(Encode, Decode, Serialize, Deserialize)]
    struct Node {
        s: String,
        n: usize,
        e: Foo,
        leaves: Vec<Node>,
    }

    fn gen_tree(height: usize, degree: usize) -> Node {
        let mut node = Node {
            leaves: vec![],
            s: format!("height is {}", height),
            n: height * degree,
            e: Foo::Bar(height),
        };
        if height == 0 {
            return node;
        }
        for _ in 0..degree {
            // Recursion should be ok for testing purposes
            node.leaves.push(gen_tree(height - 1, degree));
        }
        node
    }

    #[proc]
    fn bench_custom_encode() {
        let tree = gen_tree(HEIGHT, DEGREE);
        let samples = harness_iter(|| {
            let _bytes = encode(&tree);
        });
        print_stats("custom_encode", samples);
    }

    #[proc]
    fn bench_custom_decode() {
        let tree = gen_tree(HEIGHT, DEGREE);
        let bytes = encode(&tree);
        let samples = harness_iter(|| {
            let _got_tree: Node = decode(&bytes).unwrap();
        });
        print_stats("custom_decode", samples);
    }

    #[proc]
    fn bench_serde_encode() {
        let tree = gen_tree(HEIGHT, DEGREE);
        let samples = harness_iter(|| {
            let _bytes = rmp_serde::to_vec(&tree).unwrap();
        });
        print_stats("serde_encode", samples);
    }

    #[proc]
    fn bench_serde_decode() {
        let tree = gen_tree(HEIGHT, DEGREE);
        let bytes = rmp_serde::to_vec(&tree).unwrap();
        let samples = harness_iter(|| {
            let _got_tree: Node = rmp_serde::from_slice(&bytes).unwrap();
        });
        print_stats("serde_decode", samples);
    }
}

#[proc]
fn l_print_stats(fn_name: &str, samples: Vec<i64>) {
    assert_eq!(samples.len(), N_ITERS);
    print_stats(fn_name, samples.iter().map(|v| *v as u128).collect())
}

#[allow(clippy::unit_arg)]
fn harness_iter(mut f: impl FnMut()) -> Vec<u128> {
    // Preheating
    for _ in 0..PREHEAT_ITERS {
        std::hint::black_box(f());
    }

    let mut samples = Vec::with_capacity(N_ITERS);
    for _ in 0..N_ITERS {
        let start = Instant::now_accurate();
        std::hint::black_box(f());
        samples.push(start.elapsed().as_nanos());
    }
    samples
}

#[allow(clippy::unit_arg)]
fn harness_iter_async<F: Future>(mut f: impl FnMut() -> F) -> Vec<u128> {
    // Preheating
    fiber::block_on(async {
        for _ in 0..PREHEAT_ITERS {
            std::hint::black_box(f().await);
        }
    });

    let mut samples = Vec::with_capacity(N_ITERS);
    fiber::block_on(async {
        for _ in 0..N_ITERS {
            let start = Instant::now_accurate();
            std::hint::black_box(f().await);
            samples.push(start.elapsed().as_nanos());
        }
    });
    samples
}

/// Prints the allocations per call of `f`, which is warmed up already.
fn print_allocations(fn_name: &str, mut f: impl FnMut()) {
    let before = ALLOCATIONS.load(Ordering::Relaxed);
    for _ in 0..N_ITERS {
        f();
    }
    let allocations = ALLOCATIONS.load(Ordering::Relaxed) - before;
    println!(
        "{fn_name}: {} allocations per iteration",
        allocations as f64 / N_ITERS as f64
    );
}

fn print_stats(fn_name: &str, samples: Vec<u128>) {
    let mean: f64 = samples.iter().sum::<u128>() as f64 / N_ITERS as f64;
    let std_dev: f64 = (samples
        .into_iter()
        .fold(0f64, |sum, sample| sum + (mean - sample as f64).powi(2))
        / N_ITERS as f64)
        .sqrt();
    println!(
        "{}: {:?} +- {:?}",
        fn_name,
        Duration::from_nanos(mean as u64),
        Duration::from_nanos(std_dev as u64)
    )
}
