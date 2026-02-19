// SPDX-FileCopyrightText: 2023 SAP SE or an SAP affiliate company and IronCore contributors
// SPDX-License-Identifier: Apache-2.0

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let proto_dir = "../../proto/v1";

    #[allow(unused_mut)]
    let mut protos = vec![
        format!("{proto_dir}/vm.proto"),
        format!("{proto_dir}/host.proto"),
        format!("{proto_dir}/image.proto"),
        format!("{proto_dir}/container.proto"),
        format!("{proto_dir}/task.proto"),
    ];

    #[cfg(feature = "nats")]
    {
        protos.push(format!("{proto_dir}/nats_control.proto"));
        protos.push(format!("{proto_dir}/nats_observability.proto"));
    }

    tonic_build::configure()
        .protoc_arg("--experimental_allow_proto3_optional")
        .compile_protos(&protos, &[proto_dir])?;
    Ok(())
}
