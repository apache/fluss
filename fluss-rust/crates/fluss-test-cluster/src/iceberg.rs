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
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! An Iceberg REST catalog over S3-compatible storage, for lake integration tests.

use crate::{CLUSTER_NETWORK, docker_client, force_remove_container, run_blocking};
use std::collections::HashMap;
use testcontainers::core::{ContainerPort, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const S3_PORT: u16 = 9000;
const REST_PORT: u16 = 8181;
const S3_BUCKET: &str = "lake";
const S3_REGION: &str = "us-east-1";
const S3_USER: &str = "fluss";
const S3_PASSWORD: &str = "fluss-test";

/// Reachable by its container names from a [`crate::FlussTestingCluster`], and through
/// mapped ports from the host.
pub struct IcebergTestingCatalog {
    storage: ContainerAsync<GenericImage>,
    catalog: ContainerAsync<GenericImage>,
    container_names: [String; 2],
}

impl IcebergTestingCatalog {
    pub async fn start(testing_name: &str) -> Self {
        let storage_name = format!("iceberg-storage-{testing_name}");
        let catalog_name = format!("iceberg-catalog-{testing_name}");
        let storage = GenericImage::new(env!("RUSTFS_IMAGE"), env!("RUSTFS_VERSION"))
            .with_exposed_port(ContainerPort::Tcp(S3_PORT))
            .with_wait_for(WaitFor::message_on_either_std("started successfully"))
            .with_entrypoint("sh")
            // A bucket is a directory of the storage root.
            .with_cmd([
                "-c".to_string(),
                format!("mkdir -p /data/{S3_BUCKET} && exec /entrypoint.sh rustfs /data"),
            ])
            .with_network(CLUSTER_NETWORK)
            .with_container_name(&storage_name)
            .with_env_var("RUSTFS_ACCESS_KEY", S3_USER)
            .with_env_var("RUSTFS_SECRET_KEY", S3_PASSWORD)
            .start()
            .await
            .unwrap();
        let catalog = GenericImage::new(env!("ICEBERG_REST_IMAGE"), env!("ICEBERG_REST_VERSION"))
            .with_exposed_port(ContainerPort::Tcp(REST_PORT))
            .with_wait_for(WaitFor::message_on_either_std("Started Server"))
            .with_network(CLUSTER_NETWORK)
            .with_container_name(&catalog_name)
            .with_env_var("CATALOG_WAREHOUSE", format!("s3://{S3_BUCKET}/"))
            .with_env_var("CATALOG_IO__IMPL", "org.apache.iceberg.aws.s3.S3FileIO")
            .with_env_var(
                "CATALOG_S3_ENDPOINT",
                format!("http://{storage_name}:{S3_PORT}"),
            )
            .with_env_var("CATALOG_S3_PATH__STYLE__ACCESS", "true")
            .with_env_var("AWS_ACCESS_KEY_ID", S3_USER)
            .with_env_var("AWS_SECRET_ACCESS_KEY", S3_PASSWORD)
            .with_env_var("AWS_REGION", S3_REGION)
            .start()
            .await
            .unwrap();
        Self {
            storage,
            catalog,
            container_names: [storage_name, catalog_name],
        }
    }

    /// Server options that make a Fluss cluster tier to this catalog.
    pub fn server_conf(&self) -> HashMap<String, String> {
        let uri = format!("http://{}:{REST_PORT}", self.container_names[1]);
        HashMap::from([
            ("datalake.enabled".into(), "true".into()),
            ("datalake.format".into(), "iceberg".into()),
            ("datalake.iceberg.type".into(), "rest".into()),
            ("datalake.iceberg.uri".into(), uri),
            // The default needs Hadoop, which the server image does not bundle for Iceberg.
            // Creating tables through a REST catalog never reads or writes a file.
            (
                "datalake.iceberg.io-impl".into(),
                "org.apache.iceberg.inmemory.InMemoryFileIO".into(),
            ),
        ])
    }

    /// Iceberg catalog and storage options for a client on the host.
    pub async fn client_options(&self) -> HashMap<String, String> {
        HashMap::from([
            ("uri".into(), host_address(&self.catalog, REST_PORT).await),
            (
                "s3.endpoint".into(),
                host_address(&self.storage, S3_PORT).await,
            ),
            ("s3.access-key-id".into(), S3_USER.into()),
            ("s3.secret-access-key".into(), S3_PASSWORD.into()),
            ("s3.region".into(), S3_REGION.into()),
            ("s3.path-style-access".into(), "true".into()),
        ])
    }

    pub fn stop(&self) {
        let names = self.container_names.clone();
        run_blocking(async move {
            if let Some(docker) = docker_client().await {
                for name in &names {
                    force_remove_container(&docker, name).await;
                }
            }
        });
    }
}

async fn host_address(container: &ContainerAsync<GenericImage>, port: u16) -> String {
    let port = container.get_host_port_ipv4(port).await.unwrap();
    format!("http://127.0.0.1:{port}")
}
