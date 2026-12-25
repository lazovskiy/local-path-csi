//! CSI Identity service, shared by the controller and the agent.

use tonic::{Request, Response, Status};

use crate::csi;
use crate::csi::identity_server;
use crate::csi::plugin_capability;
use crate::csi::plugin_capability::service;
use crate::csi::plugin_capability::volume_expansion;

pub struct IdentityService;

fn service_capability(kind: service::Type) -> csi::PluginCapability {
    csi::PluginCapability {
        r#type: Some(plugin_capability::Type::Service(plugin_capability::Service { r#type: kind.into() })),
    }
}

#[tonic::async_trait]
impl identity_server::Identity for IdentityService {
    async fn get_plugin_info(
        &self,
        _: Request<csi::GetPluginInfoRequest>,
    ) -> Result<Response<csi::GetPluginInfoResponse>, Status> {
        Ok(Response::new(csi::GetPluginInfoResponse {
            name: crate::driver_name().into(),
            vendor_version: env!("CARGO_PKG_VERSION").into(),
            manifest: Default::default(),
        }))
    }

    async fn get_plugin_capabilities(
        &self,
        _: Request<csi::GetPluginCapabilitiesRequest>,
    ) -> Result<Response<csi::GetPluginCapabilitiesResponse>, Status> {
        Ok(Response::new(csi::GetPluginCapabilitiesResponse {
            capabilities: vec![
                service_capability(service::Type::ControllerService),
                service_capability(service::Type::VolumeAccessibilityConstraints),
                // Online expansion: the size limit of a mounted volume is raised in place.
                csi::PluginCapability {
                    r#type: Some(plugin_capability::Type::VolumeExpansion(plugin_capability::VolumeExpansion {
                        r#type: volume_expansion::Type::Online.into(),
                    })),
                },
            ],
        }))
    }

    async fn probe(&self, _: Request<csi::ProbeRequest>) -> Result<Response<csi::ProbeResponse>, Status> {
        Ok(Response::new(csi::ProbeResponse { ready: Some(true) }))
    }
}
