//! Configurable backend for capability and error-path contract tests.
//!
//! `Backend::CAPABILITIES` is an associated const, so a capability variant is a
//! *type*, not an instance flag. The marker types below keep the scripted
//! backend composable without letting a test mutate the advertised set at
//! runtime (which would make the handshake lie).

use std::marker::PhantomData;

use crate::backend::Backend;
use crate::capability::CapabilitySet;
use crate::context::RequestContext;
use crate::error::BackendError;
use crate::testkit::echo::{EchoBackend, EchoInput, EchoOutput};
use crate::wire::{InboundRequest, WorkerResponse};

/// Supplies the capability const for a scripted backend type.
pub trait CapabilityMarker: Send + Sync + 'static {
    const CAPABILITIES: CapabilitySet;
}

pub struct UnaryOnly;

impl CapabilityMarker for UnaryOnly {
    const CAPABILITIES: CapabilitySet = CapabilitySet::UNARY;
}

pub struct NoCapabilities;

impl CapabilityMarker for NoCapabilities {
    const CAPABILITIES: CapabilitySet = CapabilitySet::empty();
}

/// Arbitrary capability set for a scripted variant.
pub struct WithCapabilities<const BITS: u32>;

impl<const BITS: u32> CapabilityMarker for WithCapabilities<BITS> {
    const CAPABILITIES: CapabilitySet = CapabilitySet::from_bits(BITS);
}

/// Echo behavior with a marker-selected capability set and injectable failure.
pub struct ScriptedBackend<C: CapabilityMarker = UnaryOnly> {
    predict_error: Option<BackendError>,
    _capabilities: PhantomData<C>,
}

impl<C: CapabilityMarker> ScriptedBackend<C> {
    pub fn new() -> Self {
        Self {
            predict_error: None,
            _capabilities: PhantomData,
        }
    }

    pub fn failing_predict(mut self, error: BackendError) -> Self {
        self.predict_error = Some(error);
        self
    }
}

impl ScriptedBackend<UnaryOnly> {
    pub fn echo() -> Self {
        Self::new()
    }
}

impl<C: CapabilityMarker> Default for ScriptedBackend<C> {
    fn default() -> Self {
        Self::new()
    }
}

impl<C: CapabilityMarker> Backend for ScriptedBackend<C> {
    type Input = EchoInput;
    type Output = EchoOutput;
    type BatchedInput = ();
    type BatchedOutput = ();

    const CAPABILITIES: CapabilitySet = C::CAPABILITIES;

    async fn decode_request(
        &self,
        request: InboundRequest,
        ctx: &RequestContext,
    ) -> Result<Self::Input, BackendError> {
        EchoBackend.decode_request(request, ctx).await
    }

    async fn predict(
        &self,
        input: Self::Input,
        ctx: &RequestContext,
    ) -> Result<Self::Output, BackendError> {
        match &self.predict_error {
            Some(error) => Err(error.clone()),
            None => EchoBackend.predict(input, ctx).await,
        }
    }

    async fn encode_response(
        &self,
        output: Self::Output,
        ctx: &RequestContext,
    ) -> Result<WorkerResponse, BackendError> {
        EchoBackend.encode_response(output, ctx).await
    }
}
