from app.errors import Conflict
from app.inventory import change_number
from app.jsoncodec import integer
from app.releases import active


def _placeholders(ids):
    return ",".join("?" for _ in ids)


def _release_rows(db, published, document_ids):
    """Documents currently on the shelf, i.e. members of the live release."""
    if published is None:
        return {}
    ids = sorted(set(document_ids))
    if not ids:
        return {}
    rows = db.execute(
        "SELECT document_id,sequence,body FROM release_documents "
        f"WHERE generation=? AND document_id IN ({_placeholders(ids)})",
        (published["generation"], *ids),
    )
    return {row["document_id"]: (row["sequence"], row["body"]) for row in rows}


def _head_rows(db, document_ids):
    """The newest ledger (draft) version of the requested documents."""
    ids = sorted(set(document_ids))
    if not ids:
        return {}
    rows = db.execute(
        f"SELECT id,sequence,body,withdrawn FROM documents WHERE id IN ({_placeholders(ids)})", ids)
    return {row["id"]: (row["sequence"], bool(row["withdrawn"]), row["body"]) for row in rows}


def _awaiting_shelf(row, head, shelved):
    """Whether this ledger entry asks the shelf to change and still has not.

    The release high-water mark is not a shelf baseline: a rollback publishes an
    older register's membership while the change counter keeps climbing, so
    entries at or below that high-water mark can still be absent from the shelf.
    Comparing against release membership keeps the answer right through any
    number of rollbacks.

    Only the newest entry for a document can be waiting: earlier versions are
    superseded ledger rows, and a withdrawn head the release already omits has
    nothing left to shelve.
    """
    if head is None or head[0] != row["sequence"]:
        return False
    sequence, withdrawn, body = head
    if withdrawn:
        return shelved is not None
    return shelved != (sequence, body)


def _pending_documents(db, published):
    """Every document whose newest version the live release does not reflect.

    Ordered by first registration (the ledger change number of the document's
    newest entry): the head of the list is the batch that has waited longest on
    the shelf, which is what a loading order needs to be reproducible.
    """
    registered = ("(SELECT MAX(c.change_no) FROM changes AS c WHERE c.document_id=d.id)")
    if published is None:
        return [row["id"] for row in db.execute(
            "SELECT d.id FROM documents AS d WHERE d.withdrawn=0 "
            f"ORDER BY {registered}, d.id")]
    rows = db.execute(
        "SELECT d.id FROM documents AS d "
        "LEFT JOIN release_documents AS r ON r.generation=? AND r.document_id=d.id "
        "WHERE (d.withdrawn=1 AND r.document_id IS NOT NULL) "
        "OR (d.withdrawn=0 AND (r.document_id IS NULL OR r.sequence<>d.sequence OR r.body<>d.body)) "
        f"ORDER BY {registered}, d.id",
        (published["generation"],),
    )
    return [row["id"] for row in rows]


def changes_page(db, after, ceiling=None, limit=25):
    cursor = integer(after, "after")
    limit = integer(limit, "limit", 1, 100)
    head = change_number(db)
    ceiling = head if ceiling is None else integer(ceiling, "ceiling")
    if cursor > ceiling or ceiling > head:
        raise Conflict("Change cursor does not belong to this draft")
    published = active(db)
    events = db.execute(
        "SELECT change_no, document_id, sequence, withdrawn FROM changes "
        "WHERE change_no>? AND change_no<=? ORDER BY change_no LIMIT ?",
        (cursor, ceiling, limit + 1),
    ).fetchall()
    visible = events[:limit]
    document_ids = [row["document_id"] for row in visible]
    shelved = _release_rows(db, published, document_ids)
    heads = _head_rows(db, document_ids)
    page = [{"change": row["change_no"], "id": row["document_id"], "sequence": row["sequence"],
             "withdrawn": bool(row["withdrawn"]),
             "after_publication": _awaiting_shelf(row, heads.get(row["document_id"]),
                                                  shelved.get(row["document_id"]))}
            for row in visible]
    pending = _pending_documents(db, published)
    return {"changes": page, "after": page[-1]["change"] if page else cursor,
            "ceiling": ceiling, "has_more": len(events) > limit,
            "pending": len(pending), "pending_ids": pending,
            "published_generation": published["generation"] if published else 0}
