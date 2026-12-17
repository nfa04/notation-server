#![no_main]

use libfuzzer_sys::fuzz_target;
use notation_server::ids::StorePath;

fuzz_target!(|data: &[u8]| {
    if let Ok(s) = std::str::from_utf8(data) {
        if let Ok(p) = StorePath::parse(s) {
            let _ = p.is_root();
            let _ = p.ancestors();
            if let Ok(rel) = StorePath::parse("child/note.uninote") {
                let _ = p.under(&rel);
            }
        }
    }
});
