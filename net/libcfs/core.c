// SPDX-License-Identifier: GPL-2.0

/*
 * Copyright (c) 2008, 2010, Oracle and/or its affiliates. All rights reserved.
 * Use is subject to license terms.
 *
 * Copyright (c) 2011, 2017, Intel Corporation.
 */

/*
 * This file is part of Lustre, http://www.lustre.org/
 */

#include <linux/workqueue.h>
#include <lnet/lnet/lib-cpt.h>
#include <libcfs/libcfs/libcfs_debug.h>
#include <libcfs/libcfs/libcfs_private.h>
#include <lustre/obd_support.h>

struct percpu_counter obd_memory;
EXPORT_SYMBOL(obd_memory);

struct workqueue_struct *cfs_cpt_bind_workqueue(const char *wq_name,
						struct cfs_cpt_table *tbl,
						int flags, int cpt, int nthrs)
{
	cpumask_var_t *mask = cfs_cpt_cpumask(tbl, cpt);
	struct workqueue_attrs *attrs;
	struct workqueue_struct *wq;

	attrs = alloc_workqueue_attrs();
	if (!attrs)
		return ERR_PTR(-ENOMEM);

	wq = alloc_workqueue("%s", WQ_UNBOUND | flags, nthrs, wq_name);
	if (!wq) {
		free_workqueue_attrs(attrs);
		return ERR_PTR(-ENOMEM);
	}

	if (mask) {
		cpumask_copy(attrs->cpumask, *mask);
		cpus_read_lock();
		apply_workqueue_attrs(wq, attrs);
		cpus_read_unlock();
	}
	free_workqueue_attrs(attrs);

	return wq;
}
EXPORT_SYMBOL_GPL(cfs_cpt_bind_workqueue);

void obd_free_large_atomic(void *ptr, size_t size)
{
	if (is_vmalloc_addr(ptr)) {
		OBD_FREE_PRE(ptr, size, "vfreed");
		vfree_atomic(ptr);
		POISON_PTR(ptr);
	} else {
		OBD_FREE(ptr, size);
	}
}
EXPORT_SYMBOL_GPL(obd_free_large_atomic);

void libcfs_free(void *ptr, size_t size)
{
	if (likely(ptr)) {
		LIBCFS_FREE_PRE(ptr, (size), "kfreed");
		if (unlikely(size > LIBCFS_VMALLOC_SIZE))
			vfree_atomic(ptr);
		else
			kfree(ptr);
	}
}
EXPORT_SYMBOL_GPL(libcfs_free);


#ifdef CONFIG_SMP

cpumask_var_t *cfs_cpt_cpumask(struct cfs_cpt_table *cptab, int cpt)
{
	LASSERT(cpt == CFS_CPT_ANY || (cpt >= 0 && cpt < cptab->ctb_nparts));

	return cpt == CFS_CPT_ANY ?
	       &cptab->ctb_cpumask : &cptab->ctb_parts[cpt].cpt_cpumask;
}
EXPORT_SYMBOL(cfs_cpt_cpumask);

#endif
