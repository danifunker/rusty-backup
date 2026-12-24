# Synthetic 8-bit disk fixtures

`mk8bit.py` builds the disks in `trs80/`, `sam/`, `oric/`, `n88/`, `atari/`, `adam/`, `spectrum/`, `thomson/`, `bk/`
and `sharp/` from the published layouts, except the ones named below as written by MAME. No real
DOS wrote any of them, so they show that the readers follow the documentation, not that they cope with every
disk in the wild. Every file is numbered lines, `<tag> line <n>` ended by a carriage return.

Checked against something other than the script:

- `trs80/ldos-sd.jv3` and `trs80/newdos-dd.jv3` were written by MAME 0.285's `floptool` from the JV1 and DMK
  files. It also turned `ldos-sd.dmk` back into the exact `ldos-sd.jv1`.
- `floptool` read `oric/sedoric.dsk`, `n88/basic-2d.d88` and `sam/files.mgt` and wrote them as HFE; decoding those
  gave the same sectors back.
- `C4h`, the hash of `DIR/SYS`, is the value the NEWDOS/80 manual prints.
- `thomson/imgtool.fd` and `vtech/imgtool.dsk` were written by MAME 0.285's `imgtool`; `vtech/floptool.dsk` and
  `isis/*.img` by its `floptool`, which read the ISIS-II files back unchanged. These four are not from the script.
- `imgtool` lists `thomson/dd.fd` and `thomson/sd.fd` and extracts `BIG.BIN` exactly.
- `floptool` took `adam/eos.dsk` and `spectrum/opus-ds.opd` to flux and back without a change, so their sector order
  is right. It doesn't read their directories.
