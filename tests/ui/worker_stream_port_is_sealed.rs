// WorkerStreamPort is an internal engine port: only the engine crate may
// implement it. The private supertrait makes a downstream implementation
// fail to compile even though the trait itself is public.
use lite_server::application::stream_port::{
    BidiStreamOpen, OpenedWorkerStream, WorkerStreamOpen, WorkerStreamPort,
};
use lite_server::error::AppError;

struct MyPort;

#[async_trait::async_trait]
impl WorkerStreamPort for MyPort {
    async fn open(&self, _request: WorkerStreamOpen) -> Result<OpenedWorkerStream, AppError> {
        unimplemented!()
    }

    async fn open_bidi(&self, _request: BidiStreamOpen) -> Result<OpenedWorkerStream, AppError> {
        unimplemented!()
    }
}

fn main() {}
