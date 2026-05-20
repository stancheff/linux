# SPDX-License-Identifier: GPL-2.0

#
# This file is part of Lustre, http://www.lustre.org/
#

obj-$(CONFIG_LIBCFS) += libcfs.o

# Debug objects
libcfs-y := debug.o fail.o module.o tracefile.o

ifdef CONFIG_GCOV_PROFILE_LUSTRE
GCOV_PROFILE := y
endif
include $(srctree)/net/lnet/libcfs/Rules
