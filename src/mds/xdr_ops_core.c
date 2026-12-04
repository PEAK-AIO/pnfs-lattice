/*
 * Copyright (c) 2026 PeakAIO. All rights reserved.
 * SPDX-License-Identifier: LicenseRef-PeakAIO-Proprietary
 */
/*
 * xdr_ops_core.c — NFSv4.1 per-op XDR decoders and result encoders.
 */

#include <stdint.h>
#include <stdbool.h>
#include <string.h>

#include "xdr_codec.h"
#include "xdr_internal.h"
#include "delegation.h"  /* OPEN_DELEGATE_NONE/READ/WRITE */

/* From xdr_codec.c — needed for READDIR inline attr encoding. */
extern uint32_t mds_type_to_nfs4(enum mds_file_type t);

/* -----------------------------------------------------------------------
 * Per-operation argument decoders
 *
 * Each decodes from XDR into the corresponding nfs4_arg_* struct.
 * The opnum has already been consumed by the compound decoder.
 * ----------------------------------------------------------------------- */

/* Defined further down (oversized-component skip helper); forward
 * declared for the EXCHANGE_ID state_protect decoder above it. */
static bool xdr_skip_opaque_bytes(XDR *xdrs, uint32_t len);

/**
 * Consume a bitmap4 (counted uint32 array) without storing it.
 * Bounded at 64 words — far above any legal NFSv4.2 attribute or
 * operation bitmap — so a hostile length cannot spin the decoder.
 */
static bool xdr_skip_bitmap4(XDR *xdrs)
{
    uint32_t words = 0;

    if (!xdr_uint32_t(xdrs, &words)) {
        return false;
    }
    if (words > 64U) {
        return false;
    }
    for (uint32_t i = 0; i < words; i++) {
        uint32_t w;

        if (!xdr_uint32_t(xdrs, &w)) {
            return false;
        }
    }
    return true;
}

/**
 * Consume a counted array of opaques (e.g. the sec_oid4 lists inside
 * ssv_sp_parms4) without storing it.  @max_items / @max_item_len
 * bound the walk so a hostile count cannot spin the decoder.
 */
static bool xdr_skip_opaque_array(XDR *xdrs, uint32_t max_items,
                                  uint32_t max_item_len)
{
    uint32_t count = 0;

    if (!xdr_uint32_t(xdrs, &count)) {
        return false;
    }
    if (count > max_items) {
        return false;
    }
    for (uint32_t i = 0; i < count; i++) {
        uint32_t len;

        if (!xdr_uint32_t(xdrs, &len)) {
            return false;
        }
        if (len > max_item_len) {
            return false;
        }
        if (!xdr_skip_opaque_bytes(xdrs, len)) {
            return false;
        }
    }
    return true;
}

bool decode_op_sequence(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_sequence *a = &op->arg.sequence;
    uint32_t cache_this;

    if (!xdr_opaque_decode(xdrs, (char *)a->session_id, SESSION_ID_SIZE)) {
        return false;
}
    /* RFC 8881 §18.46.1: sa_sequenceid before sa_slotid on wire. */
    if (!xdr_uint32_t(xdrs, &a->seq_id)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &a->slot_id)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &a->highest_slot_id)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &cache_this)) {
        return false;
}
    a->cache_this = (cache_this != 0);
    return true;
}

/* NOLINTNEXTLINE(readability-function-cognitive-complexity) */
bool decode_op_exchange_id(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_exchange_id *a = &op->arg.exchange_id;
    uint32_t co_len = 0;
    uint32_t impl_count;

    /* client_owner4: co_verifier + co_ownerid<NFS4_OPAQUE_LIMIT> */
    if (!xdr_opaque_decode(xdrs, (char *)a->verifier, NFS4_VERIFIER_SIZE)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &co_len)) {
        return false;
}
    if (co_len > CO_OWNERID_MAX) {
        return false;
}
    if (!xdr_opaque_decode(xdrs, (char *)a->co_ownerid, co_len)) {
        return false;
}
    a->co_ownerid_len = co_len;

    /* flags */
    if (!xdr_uint32_t(xdrs, &a->eia_flags)) {
        return false;
}

    /*
     * state_protect4_a (RFC 8881 §18.35.1).  The union arm MUST be
     * consumed even for protection modes this server does not
     * implement: leaving the arm bytes on the wire desyncs the XDR
     * stream and every LATER field/op decodes as garbage — pynfs
     * EID50 surfaced this as NFS4ERR_BADXDR on the ops following an
     * SP4_SSV EXCHANGE_ID.  The discriminant is stored in a->spa_how
     * so op_exchange_id can reject SP4_SSV with the spec-mandated
     * NFS4ERR_ENCR_ALG_UNSUPP instead of a wire error.
     */
    {
        uint32_t sp_how;

        if (!xdr_uint32_t(xdrs, &sp_how)) {
            return false;
        }
        a->spa_how = sp_how;
        if (sp_how == SP4_MACH_CRED) {
            /* state_protect_ops4: spo_must_enforce + spo_must_allow. */
            if (!xdr_skip_bitmap4(xdrs)) {
                return false;
            }
            if (!xdr_skip_bitmap4(xdrs)) {
                return false;
            }
        } else if (sp_how == SP4_SSV) {
            /* ssv_sp_parms4 (§2.10.8.3): ssp_ops (two bitmaps) +
             * ssp_hash_algs<> + ssp_encr_algs<> (sec_oid4 opaques) +
             * ssp_window + ssp_num_gss_handles.  Bounds: 16 OIDs of
             * up to 128 bytes each is far above any real GSS OID. */
            uint32_t win, ngss;

            if (!xdr_skip_bitmap4(xdrs)) {
                return false;
            }
            if (!xdr_skip_bitmap4(xdrs)) {
                return false;
            }
            if (!xdr_skip_opaque_array(xdrs, 16U, 128U)) {
                return false;
            }
            if (!xdr_skip_opaque_array(xdrs, 16U, 128U)) {
                return false;
            }
            if (!xdr_uint32_t(xdrs, &win) ||
                !xdr_uint32_t(xdrs, &ngss)) {
                return false;
            }
        } else if (sp_how != SP4_NONE) {
            /* Unknown discriminant: the arm size is unknowable, so
             * the stream cannot be re-synchronised — wire error. */
            return false;
        }
    }

    /* nfs_impl_id4<1> array (optional, max 1 per RFC 8881 §18.35.1).
     * pynfs EID3 testLongArray sends 2 entries expecting NFS4ERR_BADXDR
     * (or RPC GARBAGE_ARGS).  Returning false from the decoder here
     * yields BADXDR/GARBAGE_ARGS via the existing decode-failure path. */
    if (!xdr_uint32_t(xdrs, &impl_count)) {
        return false;
}
    if (impl_count > 1U) {
        return false;
    }
    /* Skip impl_id entries by consuming raw bytes. */
    for (uint32_t i = 0; i < impl_count; i++) {
        /* nfs_impl_id4: nii_domain (string) + nii_name (string) +
         * nii_date (nfstime4). We need to skip these. */
        uint32_t slen;

        /* nii_domain */
        if (!xdr_uint32_t(xdrs, &slen)) {
            return false;
}
        if (slen > 0) {
            char skip[1024];
            uint32_t padded = (slen + 3) & ~3U;

            if (padded > sizeof(skip)) {
                return false;
}
            if (!xdr_opaque_decode(xdrs, skip, slen)) {
                return false;
}
        }
        /* nii_name */
        if (!xdr_uint32_t(xdrs, &slen)) {
            return false;
}
        if (slen > 0) {
            char skip[1024];

            if (slen > sizeof(skip)) {
                return false;
}
            if (!xdr_opaque_decode(xdrs, skip, slen)) {
                return false;
}
        }
        /* nii_date: int64 + uint32 */
        {
            int64_t s = 0;
            uint32_t ns;

            if (!xdr_int64_t(xdrs, &s)) {
                return false;
}
            if (!xdr_uint32_t(xdrs, &ns)) {
                return false;
}
        }
    }
    return true;
}

/* NOLINTNEXTLINE(readability-function-cognitive-complexity) */
bool decode_op_create_session(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_create_session *a = &op->arg.create_session;
    if (!xdr_uint64_t(xdrs, &a->clientid)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &a->seqid)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &a->csa_flags)) {
        return false;
}

    /* fore_chan_attrs (RFC 8881 §18.36.1 channel_attrs4):
     *   ca_headerpadsize, ca_maxrequestsize, ca_maxresponsesize,
     *   ca_maxresponsesize_cached, ca_maxoperations, ca_maxrequests,
     *   ca_rdma_ird<1>.
     * Capture every field into a-> so op_create_session can apply the
     * NFS4ERR_TOOSMALL / NFS4ERR_INVAL semantics required by
     * §18.36.3.  Pynfs CSESS25/28/29 and SEQ6/SEQ7 drive these. */
    {
        uint32_t pad, maxreq, maxresp, maxcached, maxops;

        if (!xdr_uint32_t(xdrs, &pad)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxreq)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxresp)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxcached)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxops)) {
            return false;
}
		a->fore_max_request_size  = maxreq;
		a->fore_max_response_size = maxresp;
		a->fore_max_response_size_cached = maxcached;
		a->fore_max_operations    = maxops;
        if (!xdr_uint32_t(xdrs, &a->fore_slots)) {
            return false;
        }
        /* ca_rdma_ird<1>: XDR upper-bound 1.  ird_count > 1 is an
         * XDR violation — pynfs CSESS19 (testRdmaArray2) sends
         * length 2 expecting NFS4ERR_BADXDR / GARBAGE_ARGS, both
         * of which our decode-failure path produces. */
        {
            uint32_t ird_count;
            if (!xdr_uint32_t(xdrs, &ird_count)) { return false; }
            if (ird_count > 1U) { return false; }
            for (uint32_t ri = 0; ri < ird_count; ri++) {
                uint32_t ird_val;
                if (!xdr_uint32_t(xdrs, &ird_val)) { return false; }
            }
        }
    }

    /* back_chan_attrs: same 7 fields.  We capture all of them into
     * a-> so op_create_session can apply the same TOOSMALL floor as
     * for the fore channel — pynfs CSESS29 (testDRCMemLeak) sets the
     * back channel's ca_maxrequestsize=10 and expects TOOSMALL. */
    {
        uint32_t pad, maxreq, maxresp, maxcached, maxops;

        if (!xdr_uint32_t(xdrs, &pad)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxreq)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxresp)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxcached)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxops)) {
            return false;
}
        a->back_max_request_size  = maxreq;
        a->back_max_response_size = maxresp;
        a->back_max_operations    = maxops;
        if (!xdr_uint32_t(xdrs, &a->back_slots)) {
            return false;
        }
        a->back_max_requests = a->back_slots;
        /* ca_rdma_ird<1> with the same XDR-bound check as the
         * fore channel; CSESS19 covers the fore-channel path but
         * the same wire constraint applies here. */
        {
            uint32_t ird_count;
            if (!xdr_uint32_t(xdrs, &ird_count)) { return false; }
            if (ird_count > 1U) { return false; }
            for (uint32_t ri = 0; ri < ird_count; ri++) {
                uint32_t ird_val;
                if (!xdr_uint32_t(xdrs, &ird_val)) { return false; }
            }
        }
    }

    /* cb_program — store in arg for backchannel use. */
    if (!xdr_uint32_t(xdrs, &a->cb_prog)) {
        return false;
}

    /*
     * RFC 8881 §2.10.8.3 / §18.36.3 — callback_sec_parms<> is an
     * array of callback_sec_parms4 entries, one per security flavor
     * the client is willing to receive callbacks under.  We capture
     * the FIRST entry (AUTH_NONE or AUTH_SYS) into a->cb_sec; the
     * legacy a->cb_sec_flavor scalar is also populated for back-
     * compat with code paths that haven't been updated to consult
     * the struct.  Subsequent entries are decoded only to advance
     * the wire cursor.
     *
     * Pynfs DELEG5/6/7 verify that the server emits CB_RECALL with
     * exactly the auth flavor (and uid/gid for AUTH_SYS) that the
     * client supplied here.
     */
    {
        uint32_t count;

        if (!xdr_uint32_t(xdrs, &count)) {
            return false;
        }
        memset(&a->cb_sec, 0, sizeof(a->cb_sec));
        a->cb_sec_flavor = NFS4_CB_AUTH_NONE;
        for (uint32_t i = 0; i < count; i++) {
            uint32_t flavor;

            if (!xdr_uint32_t(xdrs, &flavor)) {
                return false;
            }
            bool capture = (i == 0);
            if (capture) {
                a->cb_sec_flavor = flavor;
                a->cb_sec.flavor = (flavor == NFS4_CB_AUTH_SYS)
                    ? NFS4_CB_AUTH_SYS : NFS4_CB_AUTH_NONE;
            }
            if (flavor == NFS4_CB_AUTH_SYS) {
                /* authsys_parms: stamp(4) + machinename(string) +
                 * uid(4) + gid(4) + gids<>(uint32 array). */
                uint32_t stamp, mname_len, uid, gid, ngids;
                if (!xdr_uint32_t(xdrs, &stamp)) { return false; }
                if (!xdr_uint32_t(xdrs, &mname_len)) { return false; }
                if (mname_len > 255) { return false; }
                char mname_buf[256];
                if (mname_len > 0) {
                    uint32_t padded = (mname_len + 3) & ~3u;
                    if (padded > sizeof(mname_buf)) { return false; }
                    if (!xdr_opaque_decode(xdrs, mname_buf, padded)) {
                        return false;
                    }
                }
                if (!xdr_uint32_t(xdrs, &uid)) { return false; }
                if (!xdr_uint32_t(xdrs, &gid)) { return false; }
                if (!xdr_uint32_t(xdrs, &ngids)) { return false; }
                uint32_t aux_buf[NFS4_CB_AUX_GIDS_MAX] = {0};
                uint32_t kept_aux = 0;
                for (uint32_t gi = 0; gi < ngids; gi++) {
                    uint32_t aux;
                    if (!xdr_uint32_t(xdrs, &aux)) { return false; }
                    if (capture && kept_aux < NFS4_CB_AUX_GIDS_MAX) {
                        aux_buf[kept_aux++] = aux;
                    }
                }
                if (capture) {
                    a->cb_sec.sys_stamp = stamp;
                    a->cb_sec.sys_uid = uid;
                    a->cb_sec.sys_gid = gid;
                    a->cb_sec.sys_machname_len = mname_len;
                    if (mname_len > 0) {
                        memcpy(a->cb_sec.sys_machname, mname_buf,
                               mname_len);
                    }
                    a->cb_sec.sys_ngids = kept_aux;
                    if (kept_aux > 0) {
                        memcpy(a->cb_sec.sys_gids, aux_buf,
                               kept_aux * sizeof(uint32_t));
                    }
                }
            }
        }
    }
    return true;
}


bool decode_op_destroy_session(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_destroy_session *a = &op->arg.destroy_session;

    return xdr_opaque_decode(xdrs, (char *)a->session_id, SESSION_ID_SIZE);
}


bool decode_op_putfh(XDR *xdrs, struct nfs4_op *op)
{
    return xdr_nfs4_fh_decode_full(xdrs, &op->arg.putfh.fh);
}


/**
 * Consume an opaque of @p len bytes (plus XDR padding) without
 * storing it.  Used for component4 names longer than MDS_MAX_NAME:
 * the wire cursor must advance past the oversized name so the rest
 * of the COMPOUND still decodes, while the handler reports
 * NFS4ERR_NAMETOOLONG.  Chunks are multiples of 4 so per-chunk
 * xdr_opaque_decode padding consumption only fires on the final
 * partial chunk (same pattern as decode_layout_hint_attr).
 */
static bool xdr_skip_opaque_bytes(XDR *xdrs, uint32_t len)
{
    char skip[512];
    uint32_t consumed = 0;

    while (consumed < len) {
        uint32_t chunk = len - consumed;

        if (chunk > sizeof(skip)) {
            chunk = (uint32_t)sizeof(skip);
        }
        if (!xdr_opaque_decode(xdrs, skip, chunk)) {
            return false;
        }
        consumed += chunk;
    }
    return true;
}

/**
 * Decode a component4 into @p buf (capacity MDS_MAX_NAME + 1).
 *
 * Names of up to MDS_MAX_NAME (255) bytes are stored NUL-terminated.
 * Longer names are consumed from the wire and flagged via
 * @p too_long so the op handler can return NFS4ERR_NAMETOOLONG --
 * a decode failure here would surface as a connection-level XDR
 * error (EIO on the client) instead of the POSIX errno.
 */
static bool xdr_decode_component4(XDR *xdrs, char *buf, bool *too_long)
{
    uint32_t len = 0;

    *too_long = false;
    if (!xdr_uint32_t(xdrs, &len)) {
        return false;
    }
    if (len > MDS_MAX_NAME) {
        if (!xdr_skip_opaque_bytes(xdrs, len)) {
            return false;
        }
        buf[0] = '\0';
        *too_long = true;
        return true;
    }
    if (len > 0 && !xdr_opaque_decode(xdrs, buf, len)) {
        return false;
    }
    buf[len] = '\0';
    return true;
}

bool decode_op_lookup(XDR *xdrs, struct nfs4_op *op)
{
    /* component4 = utf8str_cs = opaque<> */
    return xdr_decode_component4(xdrs, op->arg.lookup.name,
                                 &op->arg.lookup.name_too_long);
}


bool decode_op_getattr(XDR *xdrs, struct nfs4_op *op)
{
    /* GETATTR args = bitmap4 attr_request.
     * Store the requested bitmap so the encoder returns only
     * the attributes the client asked for. */
    uint32_t words;

    memset(op->arg.getattr.requested, 0, sizeof(op->arg.getattr.requested));
    return xdr_nfs4_bitmap_decode(xdrs, op->arg.getattr.requested,
                                  NFS4_BITMAP_WORDS, &words);
}


bool decode_op_setattr(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_setattr *a = &op->arg.setattr;

    /* stateid4 */
    if (!xdr_nfs4_stateid_decode(xdrs, &a->stateid)) {
        return false;
    }
    /* Mark non-special stateids for validation. */
    {
        static const uint8_t zeros[12] = {0};
        static const uint8_t ones[12] = {
            0xff,0xff,0xff,0xff, 0xff,0xff,0xff,0xff,
            0xff,0xff,0xff,0xff
        };
        a->has_stateid = (memcmp(a->stateid.other, zeros, 12) != 0 &&
                          memcmp(a->stateid.other, ones, 12) != 0);
    }

    /* fattr4 */
    memset(&a->attrs, 0, sizeof(a->attrs));
    return xdr_nfs4_fattr_decode_ex(xdrs, &a->attrs, &a->mask,
                                    &a->layout_hint);
}


bool decode_op_create(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_create *a = &op->arg.create;
    uint32_t nfs_type = 0;

    a->name_too_long = false;
    a->link_target_too_long = false;

    /* createtype4: type (enum) + type-specific data. */
    if (!xdr_uint32_t(xdrs, &nfs_type)) {
        return false;
}

    switch (nfs_type) {
    case 1: a->type = MDS_FTYPE_REG;     break;
    case 2: a->type = MDS_FTYPE_DIR;     break;
    case 3: a->type = MDS_FTYPE_BLKDEV;  break;  /* NF4BLK */
    case 4: a->type = MDS_FTYPE_CHRDEV;  break;  /* NF4CHR */
    case 5: a->type = MDS_FTYPE_SYMLINK; break;
    case 6: a->type = MDS_FTYPE_SOCK;    break;  /* NF4SOCK */
    case 7: a->type = MDS_FTYPE_FIFO;    break;  /* NF4FIFO */
    default: a->type = MDS_FTYPE_REG;    break;
    }

    /*
     * RFC 8881 §18.4.2: NF4BLK / NF4CHR carry specdata1 + specdata2
     * (major/minor device numbers) before the name.  Consume them
     * so the wire cursor advances past the type-specific data.
     */
    if (nfs_type == 3 || nfs_type == 4) {
        uint32_t specdata1, specdata2;
        if (!xdr_uint32_t(xdrs, &specdata1)) { return false; }
        if (!xdr_uint32_t(xdrs, &specdata2)) { return false; }
    }

    /* Symlinks carry linkdata (linktext4 = utf8str_cs) before the name. */
    a->link_target_len = 0;
    if (nfs_type == 5) {
        uint32_t lt_len;
        if (!xdr_uint32_t(xdrs, &lt_len)) {
            return false;
        }
        if (lt_len >= sizeof(a->link_target)) {
            /* Target longer than PATH_MAX-1: consume the bytes and
             * let op_create return NFS4ERR_NAMETOOLONG. */
            if (!xdr_skip_opaque_bytes(xdrs, lt_len)) {
                return false;
            }
            a->link_target[0] = '\0';
            a->link_target_too_long = true;
        } else {
            if (lt_len > 0 &&
                !xdr_opaque_decode(xdrs, a->link_target, lt_len)) {
                return false;
            }
            a->link_target[lt_len] = '\0';
            a->link_target_len = lt_len;
        }
    }

    /* component4 objname */
    if (!xdr_decode_component4(xdrs, a->name, &a->name_too_long)) {
        return false;
}

    /* createattrs4 (fattr4) — we parse mode from it. */
    {
        struct mds_inode attrs;
        uint32_t mask;

        memset(&attrs, 0, sizeof(attrs));
        if (!xdr_nfs4_fattr_decode(xdrs, &attrs, &mask)) {
            return false;
}
        a->mode = attrs.mode;
        a->uid = attrs.uid;
        a->gid = attrs.gid;
    }
    return true;
}


bool decode_op_remove(XDR *xdrs, struct nfs4_op *op)
{
    return xdr_decode_component4(xdrs, op->arg.remove.name,
                                 &op->arg.remove.name_too_long);
}


bool decode_op_rename(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_rename *a = &op->arg.rename;

    /* oldname */
    if (!xdr_decode_component4(xdrs, a->src_name,
                               &a->src_name_too_long)) {
        return false;
}

    /* newname */
    return xdr_decode_component4(xdrs, a->dst_name,
                                 &a->dst_name_too_long);
}


bool decode_op_link(XDR *xdrs, struct nfs4_op *op)
{
    return xdr_decode_component4(xdrs, op->arg.link.name,
                                 &op->arg.link.name_too_long);
}


bool decode_op_readdir(XDR *xdrs, struct nfs4_op *op)
{
    /* READDIR4args: cookie(uint64), cookieverf(8 bytes),
     * dircount(uint32), maxcount(uint32), attr_request(bitmap4). */
    uint64_t cookie = 0;
    char verf[8];
    uint32_t dircount, maxcount;
    uint32_t words;

    memset(op->arg.readdir.requested, 0, sizeof(op->arg.readdir.requested));
    if (!xdr_uint64_t(xdrs, &cookie)) {
        return false;
}
    if (!xdr_opaque_decode(xdrs, verf, 8)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &dircount)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &maxcount)) {
        return false;
}
    if (!xdr_nfs4_bitmap_decode(xdrs, op->arg.readdir.requested,
                                NFS4_BITMAP_WORDS, &words)) {
        return false;
}

    op->arg.readdir.cookie = cookie;
    op->arg.readdir.dircount = dircount;
    op->arg.readdir.maxcount = maxcount;
    return true;
}


/* NOLINTNEXTLINE(readability-function-cognitive-complexity) */
bool decode_op_open(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_open *a = &op->arg.open;
    uint32_t seqid_unused = 0;
    uint32_t open_claim;
    uint32_t createmode;
    memset(&a->layout_hint, 0, sizeof(a->layout_hint));
    /* The per-thread ops[] scratch is reused without zeroing, so
     * every field consumed by op_open must be (re)initialised on
     * each decode -- including the CLAIM_FH path that never reads
     * a name. */
    a->name_too_long = false;

    /* seqid (deprecated in v4.1 but still on wire) */
    if (!xdr_uint32_t(xdrs, &seqid_unused)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &a->share_access)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &a->share_deny)) {
        return false;
}

    /* open_owner4: clientid + owner<> — store for per-owner state. */
    {
        uint64_t clientid_wire = 0;
        uint32_t owner_len;

        if (!xdr_uint64_t(xdrs, &clientid_wire)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &owner_len)) {
            return false;
}
        if (owner_len > NFS4_OPEN_OWNER_MAX) {
            return false;
}
        if (owner_len > 0) {
            if (!xdr_opaque_decode(xdrs, (char *)a->open_owner,
                                  owner_len)) {
                return false;
}
        }
        a->open_owner_len = owner_len;
    }

    /* openflag4: opentype (OPEN4_NOCREATE=0, OPEN4_CREATE=1) */
    {
        uint32_t opentype;

        if (!xdr_uint32_t(xdrs, &opentype)) {
            return false;
}
        a->create = (opentype == 1);
        if (a->create) {
            if (!xdr_uint32_t(xdrs, &createmode)) {
                return false;
}
            a->createmode = (enum nfs4_createmode)createmode;

            if (createmode == CREATEMODE_EXCLUSIVE4) {
                /*
                 * EXCLUSIVE4 (RFC 8881 §18.16.3): 8-byte create
                 * verifier for replay detection.  No fattr.
                 */
                if (!xdr_uint64_t(xdrs, &a->create_verf)) {
                    return false;
                }
                a->createmode = CREATEMODE_EXCLUSIVE4;
                a->mode = 0644;
                a->uid = 0;
                a->gid = 0;
            } else if (createmode == CREATEMODE_EXCLUSIVE4_1) {
                /*
                 * EXCLUSIVE4_1 (RFC 8881 §18.16.3): 8-byte verifier
                 * + fattr4.  Store verifier, then decode attrs.
                 */
                if (!xdr_uint64_t(xdrs, &a->create_verf)) {
                    return false;
                }
                a->createmode = CREATEMODE_EXCLUSIVE4_1;
                {
                    struct mds_inode attrs;
                    uint32_t mask;
                    memset(&attrs, 0, sizeof(attrs));
                    if (!xdr_nfs4_fattr_decode_ex(xdrs, &attrs, &mask,
                                                  &a->layout_hint)) {
                        return false;
                    }
                    a->mode = attrs.mode;
                    a->uid = attrs.uid;
                    a->gid = attrs.gid;
                }
            } else {
                /* UNCHECKED4 or GUARDED4: fattr4 follows. */
                if (createmode == 1) {
                    a->createmode = CREATEMODE_GUARDED4;
                } else {
                    a->createmode = CREATEMODE_UNCHECKED4;
                }
                {
                    struct mds_inode attrs;
                    uint32_t mask;
                    memset(&attrs, 0, sizeof(attrs));
                    if (!xdr_nfs4_fattr_decode_ex(xdrs, &attrs, &mask,
                                                  &a->layout_hint)) {
                        return false;
                    }
                    a->mode = attrs.mode;
                    a->uid = attrs.uid;
                    a->gid = attrs.gid;
                }
            }
        }
    }

    /* open_claim4 */
    if (!xdr_uint32_t(xdrs, &open_claim)) {
        return false;
}
    a->claim = (enum nfs4_claim_type)open_claim;

    switch (a->claim) {
    case CLAIM_NULL:
        if (!xdr_decode_component4(xdrs, a->name,
                                   &a->name_too_long)) {
            return false;
}
        break;
    case CLAIM_FH:
        /* No additional args for CLAIM_FH. */
        break;
    case CLAIM_PREVIOUS: {
        /* RFC 8881 §18.16.2: open_delegation_type4 delegate_type. */
        uint32_t dt;
        if (!xdr_uint32_t(xdrs, &dt)) {
            return false;
        }
        a->deleg_type = dt;
        break;
    }
    default:
        return false;
    }
    return true;
}


bool decode_op_close(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_close *a = &op->arg.close;
    uint32_t seqid_unused = 0;

    /* seqid (deprecated in v4.1 but on wire) */
    if (!xdr_uint32_t(xdrs, &seqid_unused)) {
        return false;
}
    return xdr_nfs4_stateid_decode(xdrs, &a->stateid);
}


bool decode_op_openattr(XDR *xdrs, struct nfs4_op *op)
{
    /* OPENATTR4args: createdir(bool). */
    uint32_t create = 0;

    if (!xdr_uint32_t(xdrs, &create)) {
        return false;
}
    op->arg.openattr.create_dir = (create != 0);
    return true;
}


bool decode_op_read(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_read *a = &op->arg.read;

    /* READ4args: stateid4 + offset(uint64) + count(uint32). */
    if (!xdr_nfs4_stateid_decode(xdrs, &a->stateid)) {
        return false;
}
    if (!xdr_uint64_t(xdrs, &a->offset)) {
        return false;
}
    return xdr_uint32_t(xdrs, &a->count);
}


bool decode_op_write(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_write *a = &op->arg.write;
    uint32_t stable_how;
    uint32_t data_len;

    /* WRITE4args: stateid4 + offset(uint64) + stable_how(uint32)
     *             + data(opaque<>). */
    if (!xdr_nfs4_stateid_decode(xdrs, &a->stateid)) {
        return false;
}
    if (!xdr_uint64_t(xdrs, &a->offset)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &stable_how)) {
        return false;
}
    /* stable_how4: UNSTABLE4=0, DATA_SYNC4=1, FILE_SYNC4=2 (RFC 8881
     * S18.32.1); any other value is not a well-formed request. */
    if (stable_how > FILE_SYNC4) {
        return false;
    }
    a->stable = stable_how;

    /* data: length-prefixed opaque. */
    if (!xdr_uint32_t(xdrs, &data_len)) {
        return false;
}
    if (data_len > MDS_XATTR_VAL_MAX) {
        return false;
}
    if (data_len > 0) {
        /* Decode into the op's scratch buffer; a->data becomes a
         * borrowed const view of it (Wave 2). */
        uint8_t *dst = nfs4_op_ensure_write_data(op);

        if (dst == NULL ||
            !xdr_opaque_decode(xdrs, (char *)dst, data_len)) {
            return false;
}
    }
    a->data_len = data_len;
    return true;
}

/* -----------------------------------------------------------------------
 * RECLAIM_COMPLETE decoder (extracted from inline case)
 * ----------------------------------------------------------------------- */

bool decode_op_reclaim_complete(XDR *xdrs, struct nfs4_op *op)
{
    struct nfs4_arg_reclaim_complete *a = &op->arg.reclaim_complete;
    uint32_t bval = 0;
    if (!xdr_uint32_t(xdrs, &bval)) { return false; }
    a->rca_one_fs = (bval != 0);
    return true;
}


bool encode_res_sequence(XDR *xdrs, const struct nfs4_result *r)
{
    const struct nfs4_res_sequence *s = &r->res.sequence;
    uint32_t status_flags = s->status_flags;

    if (!xdr_opaque_encode(xdrs, (const char *)s->session_id,
                           SESSION_ID_SIZE)) {
        return false;
}
    /* RFC 8881 §18.46.3: sr_sequenceid before sr_slotid */
    if (!xdr_uint32_t(xdrs, (uint32_t *)&s->seq_id)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, (uint32_t *)&s->slot_id)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, (uint32_t *)&s->highest_slot_id)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, (uint32_t *)&s->target_highest_slot_id)) {
        return false;
}
    return xdr_uint32_t(xdrs, &status_flags);
}


bool encode_res_exchange_id(XDR *xdrs, const struct nfs4_result *r)
{
    const struct nfs4_res_exchange_id *e = &r->res.exchange_id;
    uint64_t clientid = e->clientid;
    uint32_t seqid = e->seqid;
    uint32_t flags = e->eir_flags;
    uint32_t sp_how = 0; /* SP4_NONE */

    if (!xdr_uint64_t(xdrs, &clientid)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &seqid)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &flags)) {
        return false;
}

    /* state_protect4_r: SP4_NONE */
    if (!xdr_uint32_t(xdrs, &sp_how)) {
        return false;
}

    /* server_owner4: so_minor_id(uint64) + so_major_id(opaque<>) */
    {
        uint64_t minor_id = 0;
        char major[] = "pnfs-mds";
        char *p = major;

        if (!xdr_uint64_t(xdrs, &minor_id)) {
            return false;
}
        if (!xdr_string_encode(xdrs, &p, 256)) {
            return false;
}
    }

    /* server_scope (opaque<>) */
    {
        char scope[] = "pnfs-mds.peakaio.com";
        char *p = scope;

        if (!xdr_string_encode(xdrs, &p, 256)) {
            return false;
}
    }

    /* server_impl_id (array of nfs_impl_id4 — we return 0 entries). */
    {
        uint32_t count = 0;

        if (!xdr_uint32_t(xdrs, &count)) {
            return false;
}
    }
    return true;
}


bool encode_res_create_session(XDR *xdrs,
                                      const struct nfs4_result *r)
{
    const struct nfs4_res_create_session *cs = &r->res.create_session;
    uint32_t csr_flags = cs->csr_flags;

    if (!xdr_opaque_encode(xdrs, (const char *)cs->session_id,
                           SESSION_ID_SIZE)) {
        return false;
}

    /* csr_sequence: RFC 8881 §18.36.3 — the sequence ID used for
     * this CREATE_SESSION (echoed back to the client). */
    {
        uint32_t csr_seq = cs->csr_sequence;
        if (!xdr_uint32_t(xdrs, &csr_seq)) {
            return false;
}
    }

    if (!xdr_uint32_t(xdrs, (uint32_t *)&cs->csr_flags)) {
        return false;
}

    /* fore_chan_attrs: pad, maxreq, maxresp, maxcached, maxops, maxreqs.
     * Emit the negotiated maxrequestsize / maxoperations from the
     * compound result struct (already MIN(client, server)) so the
     * client knows the effective per-session caps.  RFC 8881
     * §18.36.4 / pynfs SEQ6+SEQ7. */
    {
        uint32_t pad = 0;
        uint32_t maxreq = (cs->fore_max_request_size > 0)
                          ? cs->fore_max_request_size : 1048576U;
        /* Wave 5 T5.2: emit the NEGOTIATED response caps stored on
         * the session (populated by op_create_session).  Zero-valued
         * fields (direct-encoder tests, replay after session
         * destruction) fall back to the server capability the
         * negotiation would have produced: the 256 KiB reply buffer
         * and the 64 KiB cached-reply default.  The historical
         * hardcoded 1 MiB maxresp promised replies the encode buffer
         * could never emit. */
        uint32_t maxresp = (cs->fore_max_response_size > 0)
                          ? cs->fore_max_response_size
                          : (uint32_t)NFS4_REPLY_BUF_SIZE;
        uint32_t maxcached = (cs->fore_max_response_size_cached > 0)
                          ? cs->fore_max_response_size_cached : 65536U;
        uint32_t maxops = (cs->fore_max_operations > 0)
                          ? cs->fore_max_operations : NFS4_MAX_OPS;
        uint32_t slots = cs->fore_slots;

        if (!xdr_uint32_t(xdrs, &pad)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxreq)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxresp)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxcached)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxops)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &slots)) {
            return false;
}
        /* ca_rdma_ird<1>: 0-length array (no RDMA). */
        {
            uint32_t rdma_ird_count = 0;
            if (!xdr_uint32_t(xdrs, &rdma_ird_count)) {
                return false;
}
        }
    }

    /* back_chan_attrs */
    {
        uint32_t pad = 0;
        uint32_t maxreq = 4096;
        uint32_t maxresp = 4096;
        uint32_t maxcached = 0;
        uint32_t maxops = 2;
        uint32_t slots = cs->back_slots;

        if (!xdr_uint32_t(xdrs, &pad)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxreq)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxresp)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxcached)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &maxops)) {
            return false;
}
        if (!xdr_uint32_t(xdrs, &slots)) {
            return false;
}
        /* ca_rdma_ird<1>: 0-length array (no RDMA). */
        {
            uint32_t rdma_ird_count = 0;
            if (!xdr_uint32_t(xdrs, &rdma_ird_count)) {
                return false;
}
        }
    }

    (void)csr_flags;
    return true;
}


bool encode_res_getfh(XDR *xdrs, const struct nfs4_result *r)
{
    /* Format selection lives in xdr_nfs4_fh_encode_desc() so that the
     * back-channel CB_* encoders emit byte-identical handles for the
     * same file (RFC 8881 S20.2 / S20.3).  Do not inline the v0/v1
     * choice here again. */
    return xdr_nfs4_fh_encode_desc(xdrs, &r->res.getfh.fh);
}


bool encode_res_getattr(XDR *xdrs, const struct nfs4_result *r)
{
    /* Use the client's requested bitmap, not all-supported. */
    const uint32_t *req = r->res.getattr.requested;

    if (r->res.getattr.has_fs_space) {
        struct xdr_fattr_fs_space fs = {
            .space_avail = r->res.getattr.space_avail,
            .space_free  = r->res.getattr.space_free,
            .space_total = r->res.getattr.space_total,
        };
        return xdr_nfs4_fattr_encode_ex(xdrs, &r->res.getattr.inode,
                                        req, &fs,
                                        r->res.getattr.fsid_major,
                                        r->res.getattr.fsid_minor,
                                        r->res.getattr.has_referral
                                            ? r->res.getattr.referral_server
                                            : NULL,
                                        r->res.getattr.has_referral
                                            ? r->res.getattr.referral_rootpath
                                            : NULL,
                                        r->res.getattr.has_referral
                                            ? r->res.getattr.referral_fs_root
                                            : NULL);
    }
    return xdr_nfs4_fattr_encode_ex(xdrs, &r->res.getattr.inode, req,
                                    NULL,
                                    r->res.getattr.fsid_major,
                                    r->res.getattr.fsid_minor,
                                    r->res.getattr.has_referral
                                        ? r->res.getattr.referral_server
                                        : NULL,
                                    r->res.getattr.has_referral
                                        ? r->res.getattr.referral_rootpath
                                        : NULL,
                                    r->res.getattr.has_referral
                                        ? r->res.getattr.referral_fs_root
                                        : NULL);
}


bool encode_res_create(XDR *xdrs, const struct nfs4_result *r)
{
    uint32_t all[NFS4_BITMAP_WORDS];

    /* Read change_info directly from the create result.  We must
     * NOT fall back to r->res.change_info.{before,after} here:
     * nfs4_res_create and nfs4_res_change_info share storage in
     * the nfs4_result union, so those fields alias parts of the
     * freshly-written create.inode (fileid, type|mode, etc.) and
     * would emit a nonsensical change_info4 (we observed values
     * like before=fileid, after=mode<<32|type pre-fix).  op_create
     * populates parent_change_before/after from the directory
     * inode, which is what RFC 8881 §18.4 requires. */
    if (!encode_change_info(xdrs,
        r->res.create.parent_change_before,
        r->res.create.parent_change_after)) {
        return false;
}
    /* cinfo followed by bitmap of attrs set. Return supported bitmap. */
    build_all_requested(all);
    return xdr_nfs4_bitmap_encode(xdrs, all, NFS4_BITMAP_WORDS);
}


static bool readdir_requested_any(const uint32_t requested[NFS4_BITMAP_WORDS])
{
    uint32_t i;

    for (i = 0; i < NFS4_BITMAP_WORDS; i++) {
        if (requested[i] != 0) {
            return true;
        }
    }
    return false;
}

static bool encode_readdir_minimal_attrs(
    XDR *xdrs,
    const struct mds_cat_dirent *entry,
    const uint32_t requested[NFS4_BITMAP_WORDS])
{
    struct mds_inode inode;
    uint32_t minimal[NFS4_BITMAP_WORDS];

    memset(&inode, 0, sizeof(inode));
    memset(minimal, 0, sizeof(minimal));
    inode.fileid = entry->fileid;
    inode.type = (enum mds_file_type)entry->type;

    if (!readdir_requested_any(requested)) {
        nfs4_bitmap_set(minimal, FATTR4_TYPE);
        nfs4_bitmap_set(minimal, FATTR4_FILEID);
    } else {
        if (nfs4_bitmap_test(requested, FATTR4_TYPE)) {
            nfs4_bitmap_set(minimal, FATTR4_TYPE);
        }
        if (nfs4_bitmap_test(requested, FATTR4_FILEID)) {
            nfs4_bitmap_set(minimal, FATTR4_FILEID);
        }
        if (nfs4_bitmap_test(requested, FATTR4_MOUNTED_ON_FILEID)) {
            nfs4_bitmap_set(minimal, FATTR4_MOUNTED_ON_FILEID);
        }
    }

    return xdr_nfs4_fattr_encode(xdrs, &inode, minimal);
}

/* One entry4 of the READDIR reply: value_follows(true) + cookie +
 * name + attrs (full fattr4 when the producer filled entry_attrs[i],
 * the minimal synthetic set otherwise). */
static bool encode_readdir_entry(XDR *xdrs,
                                 const struct nfs4_res_readdir *rd,
                                 uint32_t i, bool have_requested)
{
    int32_t value_follows = 1; /* true */
    /* Backend-assigned cookie (struct mds_cat_dirent.cookie),
     * carried through op_readdir unchanged; never the fileid. */
    uint64_t cookie = rd->entries[i].cookie;
    uint32_t name_len = (uint32_t)strlen(rd->entries[i].name);

    if (!xdr_putbool(xdrs, value_follows)) {
        return false;
    }
    /* cookie */
    if (!xdr_uint64_t(xdrs, &cookie)) {
        return false;
    }
    /* name (component4 = utf8str_cs) */
    if (!xdr_uint32_t(xdrs, &name_len)) {
        return false;
    }
    if (!xdr_opaque_encode(xdrs, rd->entries[i].name, name_len)) {
        return false;
    }

    if (have_requested && rd->entry_attrs_valid[i]) {
        /* Same fsid as GETATTR would report on this tree; the
         * plain encoder hardcodes fsid (1,0) which mismatches
         * any shard with fsid != 1 and makes the client treat
         * every entry as a filesystem crossing (auto-submount,
         * rm -rf EBUSY).  No referral context on entries. */
        return xdr_nfs4_fattr_encode_ex(xdrs, &rd->entry_attrs[i],
                                        rd->requested, NULL,
                                        (rd->fsid_major != 0)
                                            ? rd->fsid_major : 1,
                                        rd->fsid_minor,
                                        NULL, NULL, NULL);
    }
    return encode_readdir_minimal_attrs(xdrs, &rd->entries[i],
                                        rd->requested);
}

bool encode_res_readdir(XDR *xdrs, const struct nfs4_result *r)
{
    const struct nfs4_res_readdir *rd = &r->res.readdir;
    uint32_t i;
    uint8_t cookieverf[8];
    bool have_requested = readdir_requested_any(rd->requested);

    /* Borrowed scratch pages: NULL with a non-zero count means the
     * producer skipped nfs4_result_ensure_readdir(). */
    if (rd->count > 0 &&
        (rd->entries == NULL || rd->entry_attrs == NULL ||
         rd->entry_attrs_valid == NULL)) {
        return false;
    }

    /* R1.1: cookieverf = dir inode change attribute (8 bytes, BE). */
    {
        uint64_t cv = htobe64(rd->dir_change);
        memcpy(cookieverf, &cv, 8);
    }
    if (!xdr_opaque_encode(xdrs, (char *)cookieverf, 8)) {
        return false;
    }

    /* entry4 linked list: each is value_follows(bool) + entry data.
     * Final entry followed by value_follows=false + eof(bool). */
    for (i = 0; i < rd->count; i++) {
        if (!encode_readdir_entry(xdrs, rd, i, have_requested)) {
            return false;
        }
    }
    /* No more entries. */
    {
        int32_t value_follows = 0; /* false */

        if (!xdr_putbool(xdrs, value_follows)) {
            return false;
        }
    }
    /* eof */
    {
        int32_t eof_val = rd->eof ? 1 : 0;

        if (!xdr_putbool(xdrs, eof_val)) {
            return false;
        }
    }
    return true;
}

/* open_delegation4 union encoder; defined after encode_res_open. */
static bool encode_open_delegation(XDR *xdrs, const struct nfs4_res_open *o);

bool encode_res_open(XDR *xdrs, const struct nfs4_result *r)
{
    const struct nfs4_res_open *o = &r->res.open;
    /*
     * RFC 5661 / RFC 8881 §18.16.4 OPEN4resok.rflags.
     *
     * OPEN4_RESULT_LOCKTYPE_POSIX is advisory but load-bearing for
     * Linux: fs/nfs/nfs4proc.c::nfs4_proc_lock() short-circuits every
     * fcntl(F_SETLK) byte-range request to ENOLCK when this bit is
     * clear in the OPEN reply, never sending the LOCK RPC.  Since
     * this daemon implements RFC 8881 §18.10 LOCK/LOCKT/LOCKU
     * end-to-end (compound.c::OP_LOCK → lock_state.c with full
     * conflict detection and grace-period reclaim), advertise the
     * bit unconditionally so Linux clients enable their POSIX-lock
     * code path.
     *
     * Other rflags bits intentionally not set:
     *   OPEN4_RESULT_CONFIRM           — v4.0 OPEN_CONFIRM, deprecated
     *                                    by RFC 8881 sessions; never
     *                                    set on a v4.1+ server.
     *   OPEN4_RESULT_PRESERVE_UNLINKED — silly-rename is client-side
     *                                    on Linux; we don't promise
     *                                    server-side preservation.
     *   OPEN4_RESULT_MAY_NOTIFY_LOCK   — we don't implement
     *                                    CB_NOTIFY_LOCK upcalls.
     */
    uint32_t rflags = OPEN4_RESULT_LOCKTYPE_POSIX;
    const uint32_t empty_bm[NFS4_BITMAP_WORDS] = {0, 0};

    /* stateid4 */
    if (!xdr_nfs4_stateid_encode(xdrs, &o->stateid)) {
        return false;
}
    /* change_info4 */
    if (!encode_change_info(xdrs,
        o->inode.change > 0 ? o->inode.change - 1 : 0,
        o->inode.change)) {
        return false;
}
    /* rflags */
    if (!xdr_uint32_t(xdrs, &rflags)) {
        return false;
}
    /* bitmap4 attrset (attrs that were set on create) */
    if (!xdr_nfs4_bitmap_encode(xdrs, empty_bm, NFS4_BITMAP_WORDS)) {
        return false;
}

    /*
     * open_delegation4 (RFC 8881 §18.16.4) is a discriminated union
     * keyed on open_delegation_type4:
     *   case OPEN_DELEGATE_NONE     (0): void  (v4.0 / v4.1 fallback)
     *   case OPEN_DELEGATE_READ     (1): open_read_delegation4
     *   case OPEN_DELEGATE_WRITE    (2): open_write_delegation4
     *   case OPEN_DELEGATE_NONE_EXT (4): open_none_delegation4 (v4.1+)
     *
     * Pre-fix the encoder hard-coded NONE on every reply, so
     * pynfs DELEG1 (testReadDeleg) saw "Could not get delegation"
     * even when op_open had successfully called deleg_grant().
     * Now we honour o->delegation_type and emit the matching body.
     *
     * The READ / WRITE body is the same prefix for both (stateid +
     * recall=false), plus a WRITE-only nfs_space_limit4 inserted
     * between recall and permissions, plus the nfsace4 with
     * EVERYONE@.
     *
     * The NONE_EXT body (open_none_delegation4) is:
     *   why_no_delegation4 ond_why;
     *   union switch (why_no_delegation4 ond_why) {
     *     case WND4_CONTENTION:  bool ond_server_will_push_deleg;
     *     case WND4_RESOURCE:    bool ond_server_will_signal_avail;
     *     default:               void;
     *   };
     *
     * Sanitisation: any value other than the four supported types
     * collapses to OPEN_DELEGATE_NONE so a producer bug never
     * yields an unparseable wire form.
     */
    return encode_open_delegation(xdrs, o);
}

/* open_none_delegation4: ond_why + per-reason tail. */
static bool encode_open_none_ext(XDR *xdrs, const struct nfs4_res_open *o)
{
    uint32_t ond_why = o->none_reason;

    if (ond_why > WND4_IS_DIR) {
        ond_why = WND4_NOT_WANTED;
    }
    if (!xdr_uint32_t(xdrs, &ond_why)) {
        return false;
    }
    if (ond_why == WND4_CONTENTION) {
        int32_t will = o->none_will_push ? 1 : 0;
        if (!xdr_putbool(xdrs, will)) {
            return false;
        }
    } else if (ond_why == WND4_RESOURCE) {
        int32_t will = o->none_will_signal ? 1 : 0;
        if (!xdr_putbool(xdrs, will)) {
            return false;
        }
    }
    /* All other reason codes have a void tail. */
    return true;
}

/* open_read_delegation4 / open_write_delegation4 body (the
 * discriminant has already been emitted). */
static bool encode_open_deleg_body(XDR *xdrs, const struct nfs4_res_open *o,
                                   uint32_t deleg_type)
{
    /* Common to both READ and WRITE bodies: stateid + recall
     * (RFC 8881 §18.16.4).  recall=false on grant; the server
     * sets it true only inside CB_RECALL bodies. */
    if (!xdr_nfs4_stateid_encode(xdrs, &o->deleg_stateid)) {
        return false;
    }
    {
        int32_t recall = 0;
        if (!xdr_putbool(xdrs, recall)) {
            return false;
        }
    }

    if (deleg_type == OPEN_DELEGATE_WRITE) {
        /*
         * nfs_space_limit4: union switch (limitby4 limitby).
         * NFS_LIMIT_SIZE = 1 (uint64 filesize); we advertise
         * an effectively unlimited cap.  RFC 8881 §18.16.4. */
        uint32_t limitby = 1; /* NFS_LIMIT_SIZE */
        uint64_t filesize = (uint64_t)INT64_MAX;

        if (!xdr_uint32_t(xdrs, &limitby)) {
            return false;
        }
        if (!xdr_uint64_t(xdrs, &filesize)) {
            return false;
        }
    }

    /*
     * nfsace4 permissions:
     *   acetype4   = ACE4_ACCESS_ALLOWED_ACE_TYPE (0)
     *   aceflag4   = 0
     *   acemask4   = ACE4_READ_DATA (0x1) for READ deleg,
     *                ACE4_WRITE_DATA|ACE4_READ_DATA (0x3) for WRITE
     *   utf8str_mixed who = "EVERYONE@" (RFC 7530 §6.2.1.5)
     *
     * The Linux client only consults this for cache-policy
     * hints; "EVERYONE@" is the broadest valid grant. */
    {
        uint32_t acetype = 0;
        uint32_t aceflag = 0;
        uint32_t acemask = (deleg_type == OPEN_DELEGATE_WRITE)
                             ? 0x3u : 0x1u;
        const char *who = "EVERYONE@";
        uint32_t who_len = (uint32_t)strlen(who);

        if (!xdr_uint32_t(xdrs, &acetype)) {
            return false;
        }
        if (!xdr_uint32_t(xdrs, &aceflag)) {
            return false;
        }
        if (!xdr_uint32_t(xdrs, &acemask)) {
            return false;
        }
        if (!xdr_uint32_t(xdrs, &who_len)) {
            return false;
        }
        if (!xdr_opaque_encode(xdrs, who, who_len)) {
            return false;
        }
    }
    return true;
}

/* open_delegation4 union: discriminant + arm (see encode_res_open). */
static bool encode_open_delegation(XDR *xdrs, const struct nfs4_res_open *o)
{
    uint32_t deleg_type = o->delegation_type;

    if (deleg_type != OPEN_DELEGATE_READ &&
        deleg_type != OPEN_DELEGATE_WRITE &&
        deleg_type != OPEN_DELEGATE_NONE_EXT) {
        deleg_type = OPEN_DELEGATE_NONE;
    }
    if (!xdr_uint32_t(xdrs, &deleg_type)) {
        return false;
    }
    if (deleg_type == OPEN_DELEGATE_NONE) {
        return true;
    }
    if (deleg_type == OPEN_DELEGATE_NONE_EXT) {
        return encode_open_none_ext(xdrs, o);
    }
    return encode_open_deleg_body(xdrs, o, deleg_type);
}


bool encode_res_close(XDR *xdrs, const struct nfs4_result *r)
{
    return xdr_nfs4_stateid_encode(xdrs, &r->res.close.stateid);
}


bool encode_res_read(XDR *xdrs, const struct nfs4_result *r)
{
    const struct nfs4_res_read *rd = &r->res.read;
    int32_t eof_val = rd->eof ? 1 : 0;
    uint32_t len = rd->data_len;

    /* READ4resok: eof(bool) + data(opaque<>). */
    if (!xdr_putbool(xdrs, eof_val)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &len)) {
        return false;
}
    if (len > 0) {
        /* Borrowed scratch pointer: NULL with len > 0 means a
         * producer skipped nfs4_result_ensure_read() -- fail the
         * encode instead of dereferencing NULL. */
        if (rd->data == NULL ||
            !xdr_opaque_encode(xdrs, (const char *)rd->data, len)) {
            return false;
}
    }
    return true;
}


bool encode_res_write(XDR *xdrs, const struct nfs4_result *r)
{
    const struct nfs4_res_write *wr = &r->res.write;
    uint32_t count = wr->count;
    uint32_t committed = wr->committed;
    uint64_t verf = wr->write_verf;

    /* WRITE4resok: count(uint32) + committed(uint32) + writeverf(8). */
    if (!xdr_uint32_t(xdrs, &count)) {
        return false;
}
    if (!xdr_uint32_t(xdrs, &committed)) {
        return false;
}
    return xdr_uint64_t(xdrs, &verf);
}


bool encode_res_remove(XDR *xdrs, const struct nfs4_result *r)
{
    return encode_change_info(xdrs,
        r->res.change_info.before ? r->res.change_info.before : 0,
        r->res.change_info.after ? r->res.change_info.after : 1);
}


bool encode_res_rename(XDR *xdrs, const struct nfs4_result *r)
{
    /* RENAME4res: source_cinfo + target_cinfo. */
    if (!encode_change_info(xdrs,
            r->res.change_info.src_before ? r->res.change_info.src_before : 0,
            r->res.change_info.src_after ? r->res.change_info.src_after : 1)) {
        return false;
    }
    return encode_change_info(xdrs,
        r->res.change_info.before ? r->res.change_info.before : 0,
        r->res.change_info.after ? r->res.change_info.after : 1);
}


bool encode_res_link(XDR *xdrs, const struct nfs4_result *r)
{
    return encode_change_info(xdrs,
        r->res.change_info.before ? r->res.change_info.before : 0,
        r->res.change_info.after ? r->res.change_info.after : 1);
}
