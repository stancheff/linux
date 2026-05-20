# SPDX-License-Identifier: GPL-2.0

#
# This file is part of Lustre, http://www.lustre.org/
#

obj-$(CONFIG_LUSTRE) += osd_zfs.o
osd_zfs-objs := osd_handler.o osd_lproc.o osd_quota.o
osd_zfs-objs += osd_object.o osd_io.o osd_oi.o osd_xattr.o osd_index.o
osd_zfs-objs += osd_scrub.o

ifdef CONFIG_LUSTRE_FS_SPL
ccflags-y += 
ccflags-y += -I$(SPL) -I$(SPL)/include
endif
ccflags-y += -include $(srctree)/include/zfs/zfs_config.h
ccflags-y += -I$(srctree)/include/zfs/os/linux/kernel
ccflags-y += -I$(srctree)/include/zfs/os/linux/spl -I$(srctree)/include/zfs/os/linux/zfs
ccflags-y += -I$(srctree)/include/zfs 
ifndef CONFIG_LUSTRE_FS_SPL
ccflags-y += -I$(srctree)/include/zfs/spl
endif

ifdef CONFIG_GCOV_PROFILE_LUSTRE
GCOV_PROFILE := y
endif
include $(srctree)/fs/lustre/Rules
