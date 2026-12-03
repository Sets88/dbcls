import curses

from visidata import Sheet, TableSheet, IndexSheet
from visidata import ENTER

# Importing the submodules is what registers everything with visidata (via
# @VisiData.api decorators and module-level addCommand calls). Names used
# inside addCommand execstrings below resolve through the VisiData API at
# runtime, not through imports in this module.
from . import vd_plotter  # noqa: F401
from . import vd_types  # noqa: F401 — registers the `jsontype`/`urltype`/`sizetype` column types
from .vd_db_browser import DataBaseSheet, TablesSheet  # re-exported for dbcls.py
from .vd_utils import SheetWithReference
from .vd_utils import SselectSheet, SchooseSheet, ViewSheet, VarsSheet  # re-exported for dbcls.py
from .vf_funcs import LiveFormatSheet
from .vd_live import LiveRowsSheet  # re-exported for dbcls.py
from .vd_memory import release_closed_sheets  # re-exported for dbcls.py
from . import vd_aggregators  # noqa: F401 — makes `topk<N>` / any `p<N>` resolvable as aggregator names
from . import vd_lock  # noqa: F401 — installs the getkeystroke lock wrapper on import
from . import vd_idle  # noqa: F401 — installs the idle-polling get_curses_timeout wrapper (asks vd_live how long it may sleep)
from . import vd_sidebar  # noqa: F401 — installs the "b to close" hint in every sidebar title
from .vd_keys import bind_sheet_keys  # re-exported for dbcls.py; installs the per-sheet key lookup (bind_key())
from .vd_sheet_macro import queue_sheet_macro  # re-exported for dbcls.py; installs the per-sheet macro replay (vdm(..., sheet=))
from .vd_macro_sheet import MacroSheet  # VisiData's macros sheet (`gm`), which it does not re-export


IndexSheet.guide += '''- `^` to make new sheet with reference column between two sheets'''

TableSheet.guide += '''
## dbcls commands

- `zf` to prettify the current cell on a live-updating sheet (best in a split pane).
- `z Enter` to open the rows referenced in the current cell.
- `g+` to expand a list cell vertically on a new sheet.
- `g@` to type the current column as JSON (like `@` for dates), so its cells expand with `(` / `g+` and display as real JSON.  The cell itself is edited as text (parsed again with `json.loads`); inside it only what cannot be expanded further (a string, number, bool, null): `e` on a column expanded with `(`, or `z Enter` to open the object / array (`Enter` goes deeper, `e` on `key` renames, `a` / `d` add / delete).  Each change rewrites the whole JSON cell.
- `g#` to type the current column as URL: cells look unchanged, but `(` expands them into schema/domain/port/path/query/anchor, and `(` on `query` into one column per parameter.  The parts are edited like JSON's (`e` on an expanded column, `z Enter`); only the changed part is replaced in the URL text.
- `g$` to type the current column as byte size (like `$` for currency): cells display as `512B` / `880K` / `1.5G` but sort, sum and plot as the number of bytes; a cell written for humans (`2 MiB`, `3kb`) is read back into bytes.
- `gp` to draw a plotext chart from the columns you type at the prompt: `x[,bucket],y` or `x,y1,y2,…` (`Tab` completes column names); on the chart `v` draws it another way (line, line with points, points, bars) and `t` gives it a title.
- `+` also takes `topk<N>` (the N most common values of the group, as a list) and any `p<N>` percentile, not just the ones the prompt lists.
- `gT` / `gzT` to save the selected rows / column values to pipeline _vars.
- `zm` to open a macro as a sheet for a pipeline's `.VDM` (stops a recording started with `m`; else the last macro); `Y` / `gY` / `Ctrl+S` there copy / save it as `jsonl`.
- `Alt+Up` / `Alt+Down` to move the cursor 5 rows, `Alt+b` / `Alt+f` 3 columns.
'''

TableSheet.addCommand('zf', 'cell-formated-table', 'vd.push(make_formated_table(sheet))', 'Prettify cell under cursor on new sheet, live-updating as the cursor moves when shown in a split pane')
TableSheet.addCommand('g+', 'expand-vert', 'vd.push(ExpandVert(source=sheet, curcol=cursorCol))', 'Expand array vertically on new sheet')
TableSheet.addCommand('gp', 'alt-plot', 'plot_sheet(sheet)', 'Draw plotext chart from the prompted columns (x[,bucket],y or x,y1,y2,…)')
# `g@` is stock only on ColumnsSheet (type-date-selected); that binding is more
# specific than this one and keeps winning there.
TableSheet.addCommand('g@', 'type-json', 'cursorCol.type = jsontype', 'set type of current column to JSON')
# `g#` is stock only on ColumnsSheet too (type-int-selected), same as `g@` above.
TableSheet.addCommand('g#', 'type-url', 'cursorCol.type = urltype', 'set type of current column to URL')
# `g$` is stock only on ColumnsSheet too (type-currency-selected), same as `g@` above.
TableSheet.addCommand('g$', 'type-size', 'cursorCol.type = sizetype', 'set type of current column to byte size (shown as 1.5G, sorted as a number)')
IndexSheet.addCommand('^', 'reference', 'left, rights = someSelectedRows[0], someSelectedRows[1:]; vd.push(SheetWithReference(left, rights))', 'Create new sheet containing rows from first sheet and adding new row with a reference to other sheet based on value of current column')
SheetWithReference.addCommand('gz'+ENTER, 'dive-selected-cells', 'openRefCells(cursorCol, selectedRows)', 'open combined reference sheet for selected cells')
TableSheet.addCommand('z'+ENTER, 'open-cell', 'vd.push(openCellAltered(sheet, cursorCol, cursorRow))', 'open sheet with copies of rows referenced in current cell')

# Override visidata's generic '"' (dup-selected): it defers to sheet.reload(),
# which only runs when sheet.rows is still the UNLOADED sentinel. On
# LiveFormatSheet, `rows` is a property that's never UNLOADED, so that reload
# never fires and the pushed sheet keeps following the live source instead of
# freezing on the rows that were selected.
LiveFormatSheet.addCommand('"', 'dup-selected', 'vd.push(Sheet(sheet.name + "_selectedref", columns=[Column("formated", getter=lambda col, row: row)], rows=list(selectedRows) or fail("no rows selected")))', 'open a duplicate sheet with only the selected rows')

# The row pickers follow VisiData's own `g` rule — the plain key acts on the
# cursor, the g-prefixed one on the selection — so both shadow stock commands
# here: Enter (open-row) and g Enter (dive-selected).
SselectSheet.addCommand('Enter', 'sselect-confirm-current', 'sheet.confirm_current()', 'return the row under the cursor to the pipeline')
SselectSheet.addCommand('g'+ENTER, 'sselect-confirm-selected', 'sheet.confirm_selected()', 'return the selected rows to the pipeline')
SselectSheet.addCommand('q', 'sselect-abort', 'sheet.abort_selection()', 'abort the pipeline')
# SchooseSheet inherits Enter and q as they are; g Enter is narrowed back to the
# cursor row, since schoose() answers with exactly one item (see the class).
SchooseSheet.addCommand('g'+ENTER, 'schoose-confirm-current', 'sheet.confirm_current()', 'return the row under the cursor to the pipeline')
ViewSheet.addCommand('q', 'view-close', 'sheet.close_view()', 'close the view and resume the pipeline')

# .WATCH: the picker contract above, plus control over the refresh itself.
# `p` and `zi` shadow stock paste-after / addcol-incr-step, and Ctrl+R stock
# reload-sheet — all three are meaningless on a sheet whose contents are
# replaced every tick anyway.
LiveRowsSheet.addCommand('Enter', 'watch-confirm-current', 'sheet.confirm_current()', 'return the row under the cursor to the pipeline')
LiveRowsSheet.addCommand('g'+ENTER, 'watch-confirm-selected', 'sheet.confirm_selected()', 'return the selected rows to the pipeline')
LiveRowsSheet.addCommand('q', 'watch-close', 'sheet.close_view()', 'close the live sheet and end the pipeline run')
LiveRowsSheet.addCommand('Ctrl+R', 'watch-refresh', 'sheet.refresh_now()', 'refresh the live sheet now')
LiveRowsSheet.addCommand('p', 'watch-pause', 'sheet.toggle_pause()', 'pause/resume the live sheet')
LiveRowsSheet.addCommand('zi', 'watch-interval', 'sheet.set_interval()', 'set the live sheet refresh interval')
LiveRowsSheet.addCommand('gf', 'watch-filter', 'sheet.set_filter()', 'show only the rows whose current column matches a regex (! to hide them, empty to clear)')
LiveRowsSheet.addCommand('gR', 'watch-delta', 'sheet.set_delta()', 'add a column with the change of the current column over N seconds (N/s per second, empty removes)')

TableSheet.addCommand('gT', 'save-to-vars', 'save_rows_to_vars(sheet, selectedRows or [cursorRow])', 'Save selected rows (or current row) to _vars under a prompted name')
TableSheet.addCommand('gzT', 'save-col-to-vars', 'save_col_values_to_vars(sheet, cursorCol, selectedRows or [cursorRow])', 'Save selected values of current column (or current cell) to _vars as a flat list')

# `zm`: the macro on a sheet to edit and copy for .VDM (see vd_macro_sheet).
# replay=False, or a `zm` that stops a recording would be recorded into it.
Sheet.addCommand('zm', 'macro-open', 'vd.open_macro_sheet()', 'stop macro recording (if on) and open the macro as a sheet to edit and copy for .VDM', replay=False)
MacroSheet.addCommand('zm', 'macro-open-row', 'vd.open_macro_sheet(cursorRow.rows)', 'open the macro under the cursor as a sheet to edit and copy for .VDM', replay=False)

# Alt + arrow keys to move cursor faster
TableSheet.addCommand('Alt+b', 'go-left-3', 'cursorRight(-3)')
TableSheet.addCommand('Alt+f', 'go-right-3', 'cursorRight(3)')
TableSheet.addCommand('Shift+Down3', 'go-down-5', 'cursorDown(+5)')
TableSheet.addCommand('Shift+Up3', 'go-up-5', 'cursorDown(-5)')
TableSheet.bindkey('Alt+Down', 'go-down-5')
TableSheet.bindkey('Alt+Up', 'go-up-5')
# Terminal.app ("Use Option as Meta key") and iTerm2 ("Esc+") send Alt+arrow as
# Esc in front of the plain arrow.  VisiData names an Esc-prefixed key by
# whatever followed it, and for a curses key code that is the bare number:
# "Alt+259", not "Alt+Up".
TableSheet.bindkey(f'Alt+{curses.KEY_DOWN}', 'go-down-5')
TableSheet.bindkey(f'Alt+{curses.KEY_UP}', 'go-up-5')
