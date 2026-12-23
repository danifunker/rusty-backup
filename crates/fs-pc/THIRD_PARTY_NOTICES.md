# Third-party notices

`fs-pc` is MIT licensed (see `LICENSE`). The NTFS formatter embeds four template blobs in `src/ntfs_template/`:

- `attrdef.bin` (`$AttrDef`) and `upcase.bin` (`$UpCase`) are Microsoft's standard system-file data, identical on every NTFS volume of the same version.
- `secure_sds.bin` (the `$Secure:$SDS` stream) and `root_secdesc.bin` (the root directory's security descriptor) were captured from the output of `mkntfs` (ntfs-3g). They are data, not code; regenerating them from a Windows-formatted volume, or synthesising them from the published security-descriptor format, is a planned follow-up (rusty-backup licence decision D4).

The NTFS driver code itself is a clean-room implementation: no `mkntfs` or ntfs-3g source was read or translated.

## TotalImage

`src/fat_nobpb.rs` follows TotalImage's `FatFactory.cs` and `FloppyGeometry.cs`: the order in
which BPB-less floppies are probed, and the floppy geometry table. The Rust code is a port, with
changes noted in the module header. TotalImage is licensed as follows:

```
MIT License

Copyright (c) 2020-2026 TotalImage Team

Permission is hereby granted, free of charge, to any person obtaining a copy
of this software and associated documentation files (the "Software"), to deal
in the Software without restriction, including without limitation the rights
to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
copies of the Software, and to permit persons to whom the Software is
furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all
copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
SOFTWARE.
```
