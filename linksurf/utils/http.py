def content_type_from_header(value: str | None) -> str | None:
    return value.split(";", 1)[0].strip().lower() if value else None
