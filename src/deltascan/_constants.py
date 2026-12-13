import oddments as odd


_NON_BLANK_STRING = odd.Validator(
    types=str,
    allow_blank=False,
    )