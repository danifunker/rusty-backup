# Linux software RAID members

One disk from each of two sets of arrays, made by `mdadm` on Linux 7.0 in a virtual machine.

- `parts.img`: an MBR disk with four type FDh partitions, one member each of a RAID-1 (metadata 1.2), a
  3-disk RAID-5 (1.2), a 2-disk near-2 RAID-10 (1.0) and a RAID-0 (0.90). Every array held an ext2 volume with
  `numbers.txt` (the output of `seq 1 60000`) and `sub/who.txt`.
- `whole-lvm.img`: a whole-disk RAID-1 member (1.1) holding the LVM2 physical volume from
  `test_lvm2.img.zst`, so its LVs are the same.

The virtual machine ran this, with the disks as `vda` to `vde` and the physical volume as `vdf`:

```sh
modprobe -a raid0 raid1 raid10 raid456; ls /dev/vd*
Y="--run --homehost=any --bitmap=none"
yes | mdadm -C /dev/md1 $Y -N mirror -l1 -n2 -e1.2 /dev/vda1 /dev/vdb1
yes | mdadm -C /dev/md5 $Y -N parity -l5 -n3 -e1.2 /dev/vda2 /dev/vdb2 /dev/vdc2
yes | mdadm -C /dev/md3 $Y -N ten -l10 -pn2 -n2 -e1.0 /dev/vda3 /dev/vdb3
yes | mdadm -C /dev/md4 $Y -l0 -n2 -e0.90 /dev/vda4 /dev/vdb4
yes | mdadm -C /dev/md6 $Y -N lvm -l1 -n2 -e1.1 /dev/vdd /dev/vde
sleep 3; cat /proc/mdstat
for m in 1 5 3 4; do mke2fs -F -L md$m /dev/md$m; mkdir -p /m; mount /dev/md$m /m; seq 1 60000 > /m/numbers.txt; mkdir /m/sub; echo "on md$m" > /m/sub/who.txt; md5sum /m/numbers.txt; umount /m; done
dd if=/dev/vdf of=/dev/md6 bs=1M; for m in 1 5 3 4 6; do mdadm --stop /dev/md$m; done
```
