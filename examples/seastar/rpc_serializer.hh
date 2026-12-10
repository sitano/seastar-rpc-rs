/*
 * This file is open source software, licensed to you under the terms
 * of the Apache License, Version 2.0 (the "License").  See the NOTICE file
 * distributed with this work for additional information regarding copyright
 * ownership.  You may not use this file except in compliance with the License.
 *
 * You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
/*
 * Copyright 2015 Cloudius Systems
 * Modified by Ivan Prisiazhnyi <john.koepi@gmail.com>
 */
#pragma once

#include <seastar/core/print.hh>
#include <seastar/rpc/rpc.hh>
#include <seastar/rpc/lz4_compressor.hh>
#include <seastar/rpc/lz4_fragmented_compressor.hh>
#include <seastar/rpc/multi_algo_compressor_factory.hh>

using namespace seastar;

struct serializer {
};

template <typename T, typename Output>
inline
void write_arithmetic_type(Output& out, T v) {
    static_assert(std::is_arithmetic_v<T>, "must be arithmetic type");
    return out.write(reinterpret_cast<const char*>(&v), sizeof(T));
}

template <typename T, typename Input>
inline
T read_arithmetic_type(Input& in) {
    static_assert(std::is_arithmetic_v<T>, "must be arithmetic type");
    T v;
    in.read(reinterpret_cast<char*>(&v), sizeof(T));
    return v;
}

// Overloads must cover every type used in a verb signature: without one,
// C++ promotion silently routes e.g. bool/int16_t to the int32_t overload
// and float to the double one, changing the wire size.
template <typename Output>
inline void write(serializer, Output& output, bool v) { return write_arithmetic_type(output, uint8_t(v)); }
template <typename Output>
inline void write(serializer, Output& output, int8_t v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, uint8_t v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, int16_t v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, uint16_t v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, float v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, int32_t v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, uint32_t v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, int64_t v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, uint64_t v) { return write_arithmetic_type(output, v); }
template <typename Output>
inline void write(serializer, Output& output, double v) { return write_arithmetic_type(output, v); }
template <typename Input>
inline bool read(serializer, Input& input, rpc::type<bool>) { return read_arithmetic_type<uint8_t>(input) != 0; }
template <typename Input>
inline int8_t read(serializer, Input& input, rpc::type<int8_t>) { return read_arithmetic_type<int8_t>(input); }
template <typename Input>
inline uint8_t read(serializer, Input& input, rpc::type<uint8_t>) { return read_arithmetic_type<uint8_t>(input); }
template <typename Input>
inline int16_t read(serializer, Input& input, rpc::type<int16_t>) { return read_arithmetic_type<int16_t>(input); }
template <typename Input>
inline uint16_t read(serializer, Input& input, rpc::type<uint16_t>) { return read_arithmetic_type<uint16_t>(input); }
template <typename Input>
inline float read(serializer, Input& input, rpc::type<float>) { return read_arithmetic_type<float>(input); }
template <typename Input>
inline int32_t read(serializer, Input& input, rpc::type<int32_t>) { return read_arithmetic_type<int32_t>(input); }
template <typename Input>
inline uint32_t read(serializer, Input& input, rpc::type<uint32_t>) { return read_arithmetic_type<uint32_t>(input); }
template <typename Input>
inline uint64_t read(serializer, Input& input, rpc::type<uint64_t>) { return read_arithmetic_type<uint64_t>(input); }
template <typename Input>
inline int64_t read(serializer, Input& input, rpc::type<int64_t>) { return read_arithmetic_type<int64_t>(input); }
template <typename Input>
inline double read(serializer, Input& input, rpc::type<double>) { return read_arithmetic_type<double>(input); }

template <typename Output>
inline void write(serializer, Output& out, const sstring& v) {
    write_arithmetic_type(out, uint32_t(v.size()));
    out.write(v.c_str(), v.size());
}

template <typename Input>
inline sstring read(serializer, Input& in, rpc::type<sstring>) {
    auto size = read_arithmetic_type<uint32_t>(in);
    sstring ret = uninitialized_string(size);
    in.read(ret.data(), size);
    return ret;
}

// `sum` as examples/client_serde.rs sends it with bincode: two int32_t, back to back.
struct sum {
    int32_t x;
    int32_t y;
};

template <typename Output>
inline void write(serializer s, Output& out, const sum& v) { write(s, out, v.x); write(s, out, v.y); }
template <typename Input>
inline sum read(serializer s, Input& in, rpc::type<sum>) {
    auto x = read(s, in, rpc::type<int32_t>());
    return {x, read(s, in, rpc::type<int32_t>())};
}

// Both built-in algorithms. A client offers them as "LZ4_FRAGMENTED,LZ4";
// a server picks the first one, in the client's order, that it supports.
inline rpc::compressor::factory* compressor_factory() {
    static const rpc::lz4_fragmented_compressor::factory lz4_fragmented;
    static const rpc::lz4_compressor::factory lz4;
    static rpc::multi_algo_compressor_factory factory{&lz4_fragmented, &lz4};
    return &factory;
}
