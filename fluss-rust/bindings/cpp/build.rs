// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

fn main() {
    let mut bridge = cxx_build::bridge("src/lib.rs");
    if cfg!(feature = "union_read") {
        bridge.define("FLUSS_ENABLE_UNION_READ", None);
    }
    bridge
        .include("include")
        .include("src")
        .std("c++17")
        .compile("fluss-cpp-bridge");

    println!("cargo:rerun-if-changed=src/lib.rs");
    println!("cargo:rerun-if-changed=src/write_callback.hpp");
    println!("cargo:rerun-if-changed=src/commit_callback.hpp");
    println!("cargo:rerun-if-changed=include/fluss.hpp");
}
