# CP/M disks, one per machine preset

`mkcpm.sh` had cpmtools 2.23 write each of these: `HELLO.TXT`, `BIG.DAT` (40 KB, so several extents, and in
pieces round a deleted file) and `TINY.COM`, all numbered lines. They show that our disk parameters and sector
skews agree with cpmtools', not that either agrees with a disk from the real machine.

The script drops the `libdsk:format ibm1440` line from cpmtools' definitions. With it, `cpmcp` puts the
directory of `cpm86_1440k` at byte 0x9000, two tracks past the 0x4800 that the definition and `mkfs.cpm` both
give, so a disk `cpmcp` wrote with the stock definitions won't open with our preset. No real 1.44 MB CP/M-86 disk
was checked to say which is right. The other 32 disks are the same with or without such lines.

Our three double-sided CP/M-86 presets (`cpm86_320k`, `cpm86_720k`, `cpm86_1440k`) therefore open read-only and
can't be formatted: <https://www.seasip.info/Cpm/cpm86form.html> gives the 320 KB format other parameters, and says
the two bigger ones run up side 0 and back down side 1, where cpmtools takes the sides in turn. A disk written by a
real machine would settle it.

The list it read, as `preset cpmtools-format bytes`:

```
kaypro_ii kpii 204800
kaypro_4 kpiv 409600
osborne_1 osborne1 204800
osborne_1_sd osb1sssd 102400
osborne_4 osborne4 409600
epson_qx10 epsqx10 409600
dec_rx50 dec_pro 409600
cpm86_160k ibmpc-514ss 163840
cpm86_320k ibmpc-514ds 327680
cpm86_720k cpm86-720 737280
cpm86_1440k cpm86-144feat 1474560
pcw_720k cf2dd 737280
microbee_40 microbee40 409600
dreamdisk_80 dreamdisk80 819200
northstar_ssdd mdsad175 179200
northstar_dsdd mdsad350 358400
z100_ssdd zen7 163840
z100_dsdd zen8 327680
robotron_1715 1715 204800
bondwell_12 bw12 184320
bondwell_14 bw14 368640
ampro_400k ampro400d 409600
ampro_800k ampro800 819200
morrow_md3 mordsdd 409600
visual_1050 v1050 409600
memotech_03 memotech-type03 326144
memotech_07 memotech-type07 652288
rml_380z rm-sd 81920
svi_707 svi707 174080
nc200 nc200cpm 737280
p112 p112 1474560
timex_fdd3000 fdd3000_2 163840
intel_mds_dd mds-dd 512512
```
