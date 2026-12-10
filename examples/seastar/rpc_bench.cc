// Benchmark worker for `benches/cpp_client.rs`: a Seastar RPC client that
// runs timed workloads on command from stdin, so criterion can drive the C++
// client against either server over one warm connection.
//
// Protocol, one line each way:
//   stdin:  <op> <n> <iters>
//   stdout: <elapsed nanoseconds>
// Ops, the same workloads as benches/call.rs and benches/stream.rs:
//   latency    0 iters   one add() (verb 16) at a time
//   pipelined  n iters   n concurrent add() calls per iteration
//   open_close 0 iters   open a doubling stream (verb 19), close it, see EOS
//   seq_items  n iters   n ints over one long-lived stream, flush after each
//   batch_items n iters  n ints over one long-lived stream, flush once
// The program stops at EOF on stdin.

#include <fcntl.h>
#include <unistd.h>

#include <chrono>
#include <optional>
#include <sstream>

#include <seastar/core/app-template.hh>
#include <seastar/core/coroutine.hh>
#include <seastar/core/internal/pollable_fd.hh>
#include <seastar/core/when_all.hh>
#include <seastar/util/log.hh>

#include "rpc_serializer.hh"

namespace bpo = boost::program_options;

namespace {

constexpr int ADD = 16;
constexpr int DOUBLE = 19;

logger lg("rpc_bench");

using clock_type = std::chrono::steady_clock;
using proto = rpc::protocol<serializer>;

void check(bool ok, const char* what) {
    if (!ok) {
        throw std::runtime_error(what);
    }
}

// Reads stdin lines without blocking the reactor: stdin is a pipe from the
// bench, so it can be polled like a socket.
class line_reader {
    pollable_fd _fd;
    std::string _buf;
public:
    line_reader() : _fd(file_desc::from_fd(::dup(0))) {
        ::fcntl(_fd.get_file_desc().get(), F_SETFL, O_NONBLOCK);
    }

    future<std::optional<std::string>> next() {
        for (;;) {
            if (auto nl = _buf.find('\n'); nl != std::string::npos) {
                auto line = _buf.substr(0, nl);
                _buf.erase(0, nl + 1);
                co_return line;
            }
            char chunk[256];
            auto n = co_await _fd.read_some(chunk, sizeof(chunk));
            if (n == 0) {
                co_return std::nullopt;
            }
            _buf.append(chunk, n);
        }
    }
};

struct stream {
    rpc::sink<int> sink;
    rpc::source<int> source;
};

class bench {
    proto& _rpc;
    proto::client& _client;
    std::function<future<int>(proto::client&, int, int)> _add;
    std::function<future<rpc::source<int>>(proto::client&, rpc::sink<int>)> _double;
    // The long-lived stream of the *_items ops, opened on first use.
    std::optional<stream> _stream;

public:
    bench(proto& rpc, proto::client& client)
        : _rpc(rpc)
        , _client(client)
        , _add(rpc.make_client<int (int, int)>(ADD))
        , _double(rpc.make_client<rpc::source<int> (rpc::sink<int>)>(DOUBLE)) {}

    future<> add(int a, int b) {
        auto r = co_await _add(_client, a, b);
        check(r == a + b, "add: wrong sum");
    }

    future<stream> open() {
        auto sink = co_await _client.make_stream_sink<serializer, int>();
        auto source = co_await _double(_client, sink);
        co_return stream{std::move(sink), std::move(source)};
    }

    static future<> close(stream& s) {
        co_await s.sink.close();
        check(!co_await s.source(), "close: item after EOS");
    }

    static future<> receive(stream& s, int n) {
        for (int i = 0; i < n; i++) {
            auto item = co_await s.source();
            check(item && std::get<0>(*item) == i * 2, "receive: wrong item");
        }
    }

    static future<> send_seq(stream& s, int n) {
        for (int i = 0; i < n; i++) {
            co_await s.sink(i);
            co_await s.sink.flush();
        }
    }

    static future<> send_batch(stream& s, int n) {
        for (int i = 0; i < n; i++) {
            co_await s.sink(i);
        }
        co_await s.sink.flush();
    }

    // One iteration of `op`.
    future<> once(const std::string& op, int n) {
        if (op == "latency") {
            co_await add(3, 4);
        } else if (op == "pipelined") {
            std::vector<future<>> calls;
            calls.reserve(n);
            for (int i = 0; i < n; i++) {
                calls.push_back(add(i, 1));
            }
            co_await when_all_succeed(calls.begin(), calls.end());
        } else if (op == "open_close") {
            auto s = co_await open();
            co_await close(s);
        } else if (op == "seq_items" || op == "batch_items") {
            if (!_stream) {
                _stream = co_await open();
            }
            // Both directions at once: the server stops reading once its
            // replies fill a buffer nobody drains.
            auto send = op == "seq_items" ? send_seq(*_stream, n) : send_batch(*_stream, n);
            co_await when_all_succeed(std::move(send), receive(*_stream, n));
        } else {
            throw std::invalid_argument("unknown op: " + op);
        }
    }

    future<> run(line_reader& in) {
        while (auto line = co_await in.next()) {
            std::istringstream words(*line);
            std::string op;
            int n = 0;
            uint64_t iters = 0;
            words >> op >> n >> iters;

            auto started = clock_type::now();
            for (uint64_t i = 0; i < iters; i++) {
                co_await once(op, n);
            }
            auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(clock_type::now() - started);

            fmt::print("{}\n", elapsed.count());
            std::fflush(stdout);
        }

        if (_stream) {
            co_await close(*_stream);
        }
    }
};

}

int main(int ac, char** av) {
    app_template app;
    app.add_options()
        ("server", bpo::value<std::string>()->default_value("127.0.0.1:10000"), "Server address host:port")
        ("compress", bpo::value<bool>()->default_value(false), "Compress RPC traffic");

    return app.run(ac, av, [&] () -> future<int> {
        auto&& config = app.configuration();

        rpc::client_options co;
        if (config["compress"].as<bool>()) {
            co.compressor_factory = compressor_factory();
        }

        auto myrpc = proto(serializer{});
        myrpc.set_logger(&lg);
        auto client = proto::client(myrpc, co, ipv4_addr{config["server"].as<std::string>()});

        int rc = 0;
        try {
            line_reader in;
            bench b(myrpc, client);
            co_await b.run(in);
        } catch (std::exception& e) {
            fmt::print(stderr, "rpc_bench: {}\n", e.what());
            rc = 1;
        }

        co_await client.stop();
        co_return rc;
    });
}
