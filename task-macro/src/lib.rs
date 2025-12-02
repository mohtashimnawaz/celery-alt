use proc_macro::TokenStream;
use quote::quote;
use syn::{parse_macro_input, ItemFn};

#[proc_macro_attribute]
pub fn task(args: TokenStream, input: TokenStream) -> TokenStream {
    // Basic attribute parsing fallback: accept `name = "..."`, `queue = "..."`, `max_retries = N`
    let args_string = args.to_string();
    let mut name_override: Option<String> = None;
    let mut _queue: Option<String> = None;
    let mut _max_retries: Option<u32> = None;
    for part in args_string.split(',') {
        let kv: Vec<&str> = part.split('=').map(|s| s.trim()).collect();
        if kv.len() == 2 {
            let key = kv[0];
            let mut val = kv[1].trim();
            if val.starts_with('"') && val.ends_with('"') && val.len() >= 2 {
                val = &val[1..val.len()-1];
            }
            match key {
                "name" => name_override = Some(val.to_string()),
                "queue" => _queue = Some(val.to_string()),
                "max_retries" => if let Ok(n) = val.parse::<u32>() { _max_retries = Some(n); },
                _ => {}
            }
        }
    }

    let func = parse_macro_input!(input as ItemFn);
    let fn_ident = &func.sig.ident;
    let fn_name = fn_ident.to_string();
    let task_name = name_override.unwrap_or_else(|| fn_name.clone());

    // idents for wrapper and register functions
    let wrapper_ident_str = format!("__TASK_WRAPPER_{}", fn_name.to_uppercase());
    let wrapper_ident = proc_macro2::Ident::new(&wrapper_ident_str, proc_macro2::Span::call_site());
    let register_ident_str = format!("__TASK_REGISTER_{}", fn_name.to_uppercase());
    let register_ident = proc_macro2::Ident::new(&register_ident_str, proc_macro2::Span::call_site());

    let task_name_lit = proc_macro2::Literal::string(&task_name);

    // Inspect function signature: if it accepts one arg, we'll forward payload; otherwise ignore payload
    let accepts_payload = match &func.sig.inputs.len() {
        1 => true,
        _ => false,
    };

    let output = if accepts_payload {
        quote! {
            #func

            #[doc(hidden)]
            pub fn #wrapper_ident(payload: ::serde_json::Value) -> ::futures::future::BoxFuture<'static, ()> {
                Box::pin(async move { #fn_ident(payload).await })
            }

            #[ctor::ctor]
            fn #register_ident() {
                crate::task_registry::register(#task_name_lit, #wrapper_ident);
            }
        }
    } else {
        quote! {
            #func

            #[doc(hidden)]
            pub fn #wrapper_ident(_payload: ::serde_json::Value) -> ::futures::future::BoxFuture<'static, ()> {
                Box::pin(async move { #fn_ident().await })
            }

            #[ctor::ctor]
            fn #register_ident() {
                crate::task_registry::register(#task_name_lit, #wrapper_ident);
            }
        }
    };

    output.into()
}
