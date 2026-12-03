//! The inventory lens. This code runs inside the host's WASI 0.2 sandbox.
//!
//! The host feeds validated events into this component and queries the
//! projected state through the `lens` world exports.

#[allow(warnings)]
mod bindings {
    wit_bindgen::generate!({
        path: "../../wit/lens.wit",
        world: "lens",
    });
}

use bindings::lensdb::inventory::types::{Event, ProductView};
use bindings::Guest;
use std::cell::RefCell;
use std::collections::HashMap;

thread_local! {
    // In-memory state projected from the log
    static STATE: RefCell<HashMap<String, ProductView>> = RefCell::new(HashMap::new());
}

struct Component;

impl Guest for Component {
    // PRE-COMMIT INVARIANT VERIFICATION:
    // Guarantees data integrity before the host touches the disk!
    fn validate_event(e: Event) -> Result<(), String> {
        STATE.with(|state| {
            let map = state.borrow();
            match e {
                Event::Registered(reg) => {
                    if map.contains_key(&reg.sku) {
                        return Err(format!("Item '{}' is already registered", reg.sku));
                    }
                    if reg.price_cents == 0 {
                        return Err("Price must be greater than zero".into());
                    }
                    Ok(())
                }
                Event::Adjusted(adj) => match map.get(&adj.sku) {
                    Some(prod) => {
                        // Enforce non-negative stock invariant!
                        if prod.current_stock + adj.delta < 0 {
                            Err(format!(
                                "Insufficient stock for '{}'. Current: {}, Requested delta: {}",
                                adj.sku, prod.current_stock, adj.delta
                            ))
                        } else {
                            Ok(())
                        }
                    }
                    None => Err(format!("Item '{}' not found", adj.sku)),
                },
            }
        })
    }

    fn apply_event(e: Event) {
        STATE.with(|state| {
            let mut map = state.borrow_mut();
            match e {
                Event::Registered(reg) => {
                    map.insert(
                        reg.sku.clone(),
                        ProductView {
                            sku: reg.sku,
                            name: reg.name,
                            price_cents: reg.price_cents,
                            current_stock: 0,
                        },
                    );
                }
                Event::Adjusted(adj) => {
                    if let Some(prod) = map.get_mut(&adj.sku) {
                        prod.current_stock += adj.delta;
                    }
                }
            }
        });
    }

    fn get_product(sku: String) -> Option<ProductView> {
        STATE.with(|state| state.borrow().get(&sku).cloned())
    }
}

bindings::export!(Component with_types_in bindings);
