# Third-party notices

Astrocyte is licensed under the [MIT License](LICENSE). Its dependencies retain
their own licenses.

Most session parsers are adapted from tokscale. The crate that contains them
names them in its [component list](crates/astrocyte-readers/licenses/components.json),
with the [full notice](crates/astrocyte-readers/licenses/tokscale.md). Parts of a
release that belong to no crate go in the [program's own list](licenses/components.json),
which is empty today.

Release ZIPs carry a generated `THIRD-PARTY-NOTICES.md` next to the executable. It
contains both lists, the licenses of the Rust dependencies and those of the C code
compiled into them.
