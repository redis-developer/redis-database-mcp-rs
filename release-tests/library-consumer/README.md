# Packaged-library consumer fixture

This crate is intentionally excluded from the workspace. The release check
copies it, points the copy's `redis-mcp` dependency at Cargo's extracted
package, and compiles it with minimal, default, and full library feature
selections. It has no direct tower-mcp or redis-tower dependency, so it also
proves that the library's re-exports are enough to merge routers and wrap
clients.
