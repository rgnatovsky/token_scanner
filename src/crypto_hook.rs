use titanrt::connector::features::reqwest::stream::descriptor::ReqwestStreamDescriptor;
use titanrt::connector::features::reqwest::stream::event::ReqwestEvent;
use titanrt::connector::HookArgs;
use titanrt::io::ringbuffer::RingSender;
use titanrt::utils::{NullReducer, NullState};

#[derive(Debug, Clone)]
pub struct CryptoEvent {}

pub fn crypto_hook(
    args: HookArgs<
        ReqwestEvent,
        RingSender<CryptoEvent>,
        NullReducer,
        NullState,
        ReqwestStreamDescriptor,
    >,
) {
    if args.raw.is_success() {
    } else {
    }
}
