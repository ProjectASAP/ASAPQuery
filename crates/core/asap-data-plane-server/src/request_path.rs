//! The path a server may read in a request, however it is spelled.

/// `path` percent-decoded once, without empty, `.` and `..` segments and
/// without a trailing slash: `//api/v1/%69mport/` is `/api/v1/import`.
pub(crate) fn normalized(path: &str) -> String {
    let decoded = percent_encoding::percent_decode_str(path).decode_utf8_lossy();
    let mut segments = Vec::new();
    for segment in decoded.split('/') {
        match segment {
            "" | "." => {}
            ".." => {
                segments.pop();
            }
            segment => segments.push(segment),
        }
    }
    format!("/{}", segments.join("/"))
}

#[cfg(test)]
mod tests {
    use super::normalized;

    #[test]
    fn every_spelling_of_a_path_is_one_path() {
        for path in [
            "/api/v1/import",
            "/api/v1/import/",
            "//api///v1/import//",
            "/api/v1/%69mport",
            "/api%2Fv1/import",
            "/api/v1/./x/../import",
            "/../api/v1/x/%2e%2E/import",
        ] {
            assert_eq!(normalized(path), "/api/v1/import", "{path}");
        }
        for path in ["/api/v1/import/prometheus", "/api/v1/imports", "/"] {
            assert_eq!(normalized(path), path);
        }
    }
}
