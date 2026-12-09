use std::env;
use std::io;

use subtle::ConstantTimeEq;
use tonic::metadata::{Ascii, MetadataValue};
use tonic::service::Interceptor;
use tonic::{Request, Status};

#[derive(Clone, Default)]
pub struct ClientToken(Option<MetadataValue<Ascii>>);

impl ClientToken {
    pub fn new(token: &str) -> io::Result<Self> {
        if token.is_empty() {
            return Ok(Self::default());
        }
        let mut bearer = MetadataValue::try_from(format!("Bearer {token}")).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "invalid STRATA_CLIENT_TOKEN")
        })?;
        bearer.set_sensitive(true);
        Ok(Self(Some(bearer)))
    }

    pub fn from_env() -> io::Result<Self> {
        match env::var("STRATA_CLIENT_TOKEN") {
            Ok(token) => Self::new(&token),
            Err(env::VarError::NotPresent) => Ok(Self::default()),
            Err(env::VarError::NotUnicode(_)) => Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid STRATA_CLIENT_TOKEN",
            )),
        }
    }

    pub(crate) fn authorize(&self, request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(expected) = &self.0
            && !request
                .metadata()
                .get("authorization")
                .is_some_and(|given| {
                    given
                        .as_encoded_bytes()
                        .ct_eq(expected.as_encoded_bytes())
                        .into()
                })
        {
            return Err(Status::unauthenticated("client token required"));
        }
        Ok(request)
    }
}

impl Interceptor for ClientToken {
    fn call(&mut self, mut request: Request<()>) -> Result<Request<()>, Status> {
        if let Some(bearer) = &self.0 {
            request
                .metadata_mut()
                .insert("authorization", bearer.clone());
        }
        Ok(request)
    }
}
