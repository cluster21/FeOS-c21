// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

mod setup;

use anyhow::Result;
use host_service::RestartSignal;
use image_service::IMAGE_SERVICE_SOCKET;
use nix::unistd::Uid;
use setup::*;
use task_service::TASK_SERVICE_SOCKET;
use tokio::{fs, net::UnixListener, sync::mpsc};
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tracing::{error, info, warn};

pub async fn run_server(restarted_after_upgrade: bool) -> Result<()> {
    println!(
        "
    ███████╗███████╗ ██████╗ ███████╗
    ██╔════╝██╔════╝██╔═══██╗██╔════╝
    █████╗  █████╗  ██║   ██║███████╗
    ██╔══╝  ██╔══╝  ██║   ██║╚════██║
    ██║     ███████╗╚██████╔╝███████║
    ╚═╝     ╚══════╝ ╚═════╝ ╚══════╝
                 v{}
    ",
        feos_utils::version::full_version_string()
    );

    let telemetry_config = feos_telemetry::config::TelemetryConfig::default();
    let (log_handle, telemetry_guard) = feos_telemetry::init_telemetry(&telemetry_config);

    if !Uid::current().is_root() {
        warn!("Not running as root! (uid: {})", Uid::current());
    }

    let mut ntp_servers = Vec::new();

    if !restarted_after_upgrade {
        if std::process::id() == 1 {
            ntp_servers = perform_first_boot_initialization().await?;
        }
    } else {
        info!("Main: Skipping one-time initialization on restart after upgrade.");
    }

    let vm_db_url = setup_database().await?;

    let (restart_tx, mut restart_rx) = mpsc::channel::<RestartSignal>(1);

    #[cfg(feature = "otel")]
    let workload_metrics = telemetry_guard
        .metrics_catalog()
        .map(|catalog| catalog.workload.clone());

    let vm_service = initialize_vm_service(
        &vm_db_url,
        #[cfg(feature = "otel")]
        workload_metrics.clone(),
    )
    .await?;
    let container_service = initialize_container_service(
        #[cfg(feature = "otel")]
        workload_metrics.clone(),
    )
    .await?;

    let host_service = initialize_host_service(restart_tx.clone(), log_handle, ntp_servers);

    let image_service = initialize_image_service(
        #[cfg(feature = "otel")]
        workload_metrics,
    )
    .await?;
    let task_service = initialize_task_service().await?;

    let tcp_addr = "[::]:1337".parse().unwrap();

    fs::remove_file(IMAGE_SERVICE_SOCKET).await.ok();
    let image_uds = UnixListener::bind(IMAGE_SERVICE_SOCKET)?;
    let image_uds_stream = UnixListenerStream::new(image_uds);

    fs::remove_file(TASK_SERVICE_SOCKET).await.ok();
    let task_uds = UnixListener::bind(TASK_SERVICE_SOCKET)?;
    let task_uds_stream = UnixListenerStream::new(task_uds);

    // Build gRPC servers — with metrics middleware when otel is enabled
    #[cfg(feature = "otel")]
    let (tcp_server, image_unix_socket_server, task_unix_socket_server) = {
        type BoxedServer = std::pin::Pin<
            Box<dyn std::future::Future<Output = Result<(), tonic::transport::Error>> + Send>,
        >;
        if let Some(catalog) = telemetry_guard.metrics_catalog() {
            let layer = feos_telemetry::middleware::grpc_metrics::GrpcMetricsLayer::new(
                catalog.grpc.clone(),
            );
            let tcp: BoxedServer = Box::pin(
                Server::builder()
                    .layer(layer.clone())
                    .add_service(vm_service)
                    .add_service(container_service)
                    .add_service(host_service)
                    .serve(tcp_addr),
            );
            let image: BoxedServer = Box::pin(
                Server::builder()
                    .layer(layer.clone())
                    .add_service(image_service)
                    .serve_with_incoming(image_uds_stream),
            );
            let task: BoxedServer = Box::pin(
                Server::builder()
                    .layer(layer)
                    .add_service(task_service)
                    .serve_with_incoming(task_uds_stream),
            );
            (tcp, image, task)
        } else {
            let tcp: BoxedServer = Box::pin(
                Server::builder()
                    .add_service(vm_service)
                    .add_service(container_service)
                    .add_service(host_service)
                    .serve(tcp_addr),
            );
            let image: BoxedServer = Box::pin(
                Server::builder()
                    .add_service(image_service)
                    .serve_with_incoming(image_uds_stream),
            );
            let task: BoxedServer = Box::pin(
                Server::builder()
                    .add_service(task_service)
                    .serve_with_incoming(task_uds_stream),
            );
            (tcp, image, task)
        }
    };

    #[cfg(not(feature = "otel"))]
    let (tcp_server, image_unix_socket_server, task_unix_socket_server) = (
        Server::builder()
            .add_service(vm_service)
            .add_service(container_service)
            .add_service(host_service)
            .serve(tcp_addr),
        Server::builder()
            .add_service(image_service)
            .serve_with_incoming(image_uds_stream),
        Server::builder()
            .add_service(task_service)
            .serve_with_incoming(task_uds_stream),
    );

    info!("Main: Public gRPC Server listening on {tcp_addr}");
    info!("Main: Internal ImageService listening on Unix socket {IMAGE_SERVICE_SOCKET}");
    info!("Main: Internal TaskService listening on Unix socket {TASK_SERVICE_SOCKET}");

    tokio::select! {
        res = tcp_server => {
            if let Err(e) = res {
                error!("TCP server failed: {e}");
            }
        },
        res = image_unix_socket_server => {
             if let Err(e) = res {
                error!("Image unix socket server failed: {e}");
            }
        },
        res = task_unix_socket_server => {
             if let Err(e) = res {
                error!("Task unix socket server failed: {e}");
            }
        },
        Some(RestartSignal(new_binary_path)) = restart_rx.recv() => {
            if let Err(e) = handle_upgrade(&new_binary_path, &telemetry_guard) {
                error!("Upgrade failed: {e}");
            }
        }
    };

    Ok(())
}
