"""Use the same four Codeforces rating bands in the picker and rules card."""

DIVISIONS = ('D1', 'D2', 'D3', 'D4')
CUTOFFS = (2600, 2300, 2000)


def division_label(value):
    return f'Div. {value[1:]}' if value in DIVISIONS else value


def suggested(rating):
    return next((key for key, cutoff in zip(DIVISIONS, CUTOFFS) if rating >= cutoff), DIVISIONS[-1])


def band(division):
    i = DIVISIONS.index(division)
    if i == 0:
        return f'{CUTOFFS[0]}+'
    if i == len(CUTOFFS):
        return f'< {CUTOFFS[-1]}'
    return f'{CUTOFFS[i]}–{CUTOFFS[i-1] - 1}'
