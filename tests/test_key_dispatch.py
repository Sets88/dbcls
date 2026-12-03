"""Tests for EditorShell._dispatch: key remapping and the tmux-style Ctrl+X prefix.

Key codes used here are the encoded (bitfield) codes shown in debug mode
(Ctrl+D): K(x) = x << 2, Alt combos get bit 0, Ctrl+X-prefixed combos bit 1.
"""
from unittest.mock import MagicMock

import pytest

from dbcls.editor import (
    EditorShell,
    K,
    KEY_PREFIX_TRIGGER,
    key_alt,
    key_char,
    key_csi,
    key_pfx,
    key_text,
)
from tests.fakes import make_shell

CTRL_X = '\x18'
ENTER = '\n'
SHIFT_TAB = 353  # curses.KEY_BTAB


make_editor = make_shell


def bind(ed, name, key):
    """Bind `name` to `key` and return the list its invocations are recorded in."""
    calls = []
    ed.commands.add(name, lambda: calls.append(name))
    ed.commands.bind(name, key)
    return calls


class TestRemap:
    def test_plain_key_runs_bound_action(self):
        ed = make_editor()
        calls = bind(ed, 'newline', K(ord(ENTER)))
        ed._dispatch(ENTER)
        assert calls == ['newline']

    def test_remapped_key_acts_as_target(self):
        # Tab (36) remapped to Shift+Tab (1412) — the docs/editor.md swap example
        ed = make_editor()
        calls = bind(ed, 'show_prediction', K(SHIFT_TAB))
        ed.keys.remap_table[K(ord('\t'))] = K(SHIFT_TAB)
        ed._dispatch('\t')
        assert calls == ['show_prediction']

    def test_remap_to_prefix_trigger_arms_prefix(self):
        # A key remapped to Ctrl+X must start a prefix sequence
        ed = make_editor()
        ed.keys.remap_table[K(SHIFT_TAB)] = KEY_PREFIX_TRIGGER
        ed._dispatch(SHIFT_TAB)
        assert ed.keys.prefix_pending is True


class TestRemapConfig:
    """--key-remap / DBCLS_KEY_REMAP is applied while curses is already up:
    a bad string goes to the status bar, never to stdout."""

    @staticmethod
    def _editor(remap):
        import curses
        from dbcls.dbcls import DbEditor
        curses.COLORS = 256  # the curses module is a MagicMock in tests
        stdscr = MagicMock()
        stdscr.getmaxyx.return_value = (24, 80)
        return DbEditor(stdscr, remap_config=remap)

    def test_a_good_string_fills_the_remap_table(self, capsys):
        ed = self._editor('36:1412')
        assert ed.keys.remap_table[36] == 1412
        assert capsys.readouterr().out == ''

    def test_a_bad_string_is_reported_in_the_status_bar_not_on_stdout(self, capsys):
        ed = self._editor('36-1412')
        captured = capsys.readouterr()
        assert captured.out == '' and captured.err == ''
        assert 'Invalid key remap' in ed.renderer.status_notification

    def test_the_docs_examples_raise_no_notice(self):
        ed = self._editor('36:1412,1412:36,42:457,696:457')
        assert ed.renderer.status_notification is None

    def test_a_code_from_the_earlier_numbering_is_named_with_its_new_one(self, monkeypatch):
        """`†` used to be 32896, its bare ordinal; nothing produces that number
        any more, and an entry that silently stopped working is exactly what
        must not happen."""
        import curses
        monkeypatch.setattr(curses, 'keyname', lambda code: b'')
        ed = self._editor('32896:465')
        assert f'32896 is now {key_text("†")}' in ed.renderer.status_notification
        assert ed.keys.remap_table[32896] == 465    # still there, as written
        assert ed.renderer.status_notification_error is True


class TestOverlays:
    """A pushed overlay (the LLM chat, the lock screen) takes every key."""

    def _overlay(self):
        overlay = MagicMock()
        overlay.keys = []
        overlay.handle_key = overlay.keys.append
        return overlay

    def test_a_pushed_overlay_gets_the_keys_instead_of_the_editor(self):
        ed = make_editor()
        calls = bind(ed, 'newline', K(ord(ENTER)))
        overlay = self._overlay()
        ed._overlays.append(overlay)
        ed._dispatch(ENTER)
        assert calls == []
        assert overlay.keys == [K(ord(ENTER))]

    def test_the_topmost_overlay_wins(self):
        ed = make_editor()
        below, above = self._overlay(), self._overlay()
        ed._overlays.extend([below, above])
        ed._dispatch(ENTER)
        assert above.keys and not below.keys

    def test_tick_runs_on_idle_without_a_key(self):
        ed = make_editor()
        overlay = self._overlay()
        ed._overlays.append(overlay)
        assert ed._dispatch_pre_hook(-1) is True
        overlay.tick.assert_called_once()
        assert overlay.keys == []

    def test_a_resize_reaches_the_renderer_and_not_the_overlay(self):
        # The overlay is drawn with the renderer's screen size; the resize is
        # not a key for it to handle.
        import curses
        ed = make_editor()
        overlay = self._overlay()
        ed._overlays.append(overlay)
        ed._dispatch(curses.KEY_RESIZE)
        ed.renderer.resize.assert_called_once()
        assert overlay.keys == []

    def test_popping_gives_the_keys_back_to_the_editor(self):
        ed = make_editor()
        calls = bind(ed, 'newline', K(ord(ENTER)))
        overlay = self._overlay()
        ed._overlays.append(overlay)
        ed.pop_overlay(overlay)
        ed._dispatch(ENTER)
        assert calls == ['newline']


class TestTextVsSpecialKeys:
    """get_wch() returns a str for typed text and an int for special keys —
    the only way to tell them apart, since curses constants overlap the
    printable Unicode range."""

    def test_a_typed_character_is_text(self):
        ed = make_editor()
        ed._dispatch('x')
        ed.textarea.insert_printable.assert_called_with(K(ord('x')))

    def test_a_special_key_is_not_text(self):
        ed = make_editor()
        ed._dispatch(269)                               # F5, which is also 'č'
        key = ed.textarea.insert_printable.call_args[0][0]
        assert key == K(269) and key_char(key) == ''

    def test_the_character_of_the_same_number_is(self):
        ed = make_editor()
        ed._dispatch('č')
        key = ed.textarea.insert_printable.call_args[0][0]
        assert key == key_text('č') and key_char(key) == 'č'

    def test_a_typed_character_does_not_run_the_command_of_a_key(self):
        """'ą' is 261, KEY_RIGHT: typing it used to move the cursor."""
        ed = make_editor()
        calls = bind(ed, 'move_right', K(261))
        ed._dispatch('ą')
        assert calls == []
        ed._dispatch(261)
        assert calls == ['move_right']

    def test_a_remap_of_a_key_leaves_the_character_alone(self):
        ed = make_editor()
        calls = bind(ed, 'run_query', key_alt(ord('r')))
        ed.keys.remap_table[K(261)] = key_alt(ord('r'))
        ed._dispatch('ą')
        assert calls == []

    def test_a_character_can_be_remapped_by_its_own_code(self):
        # `†` → Alt+T, the docs/editor.md example
        ed = make_editor()
        calls = bind(ed, 'browse', key_alt(ord('t')))
        ed.keys.remap_table[key_text('†')] = key_alt(ord('t'))
        ed._dispatch('†')
        assert calls == ['browse']


#: Real ncurses button masks — conftest replaces curses with a MagicMock, and
#: mocked masks make every `bstate & BUTTON…` test truthy, so the first branch
#: would always win.
BUTTON1_PRESSED = 0x0002
BUTTON1_CLICKED = 0x0004
BUTTON1_DOUBLE_CLICKED = 0x0008
BUTTON1_TRIPLE_CLICKED = 0x0010
BUTTON1_RELEASED = 0x0001
BUTTON4_PRESSED = 0x80000
BUTTON5_PRESSED = 0x8000000


@pytest.fixture
def mouse_masks(monkeypatch):
    import curses
    monkeypatch.setattr(curses, 'BUTTON1_PRESSED', BUTTON1_PRESSED, raising=False)
    monkeypatch.setattr(curses, 'BUTTON1_CLICKED', BUTTON1_CLICKED, raising=False)
    monkeypatch.setattr(curses, 'BUTTON4_PRESSED', BUTTON4_PRESSED, raising=False)


@pytest.mark.usefixtures('mouse_masks')
class TestMouse:
    """The wheel must arrive as Up/Down; the raw KEY_MOUSE code is a printable
    character ('ƙ') and would otherwise be typed into whatever has focus."""

    def _mouse(self, ed, bstate):
        import curses
        curses.getmouse.return_value = (0, 10, 5, 0, bstate)
        ed._dispatch(curses.KEY_MOUSE)

    def test_wheel_becomes_up_and_down(self):
        import curses
        ed = make_editor()
        up = bind(ed, 'move_up', K(curses.KEY_UP))
        down = bind(ed, 'move_down', K(curses.KEY_DOWN))
        self._mouse(ed, BUTTON4_PRESSED)
        self._mouse(ed, BUTTON5_PRESSED)
        assert up == ['move_up'] and down == ['move_down']
        ed.textarea.insert_printable.assert_not_called()

    def test_the_wheel_reaches_an_overlay_as_a_movement_key(self):
        import curses
        ed = make_editor()
        overlay = MagicMock()
        overlay.keys = []
        overlay.handle_key = overlay.keys.append
        ed._overlays.append(overlay)
        self._mouse(ed, BUTTON4_PRESSED)
        assert overlay.keys == [K(curses.KEY_UP)]

    def test_a_click_goes_to_the_overlay_that_wants_it(self):
        ed = make_editor()
        overlay = MagicMock()
        overlay.clicks = []
        overlay.handle_click = lambda mx, my: overlay.clicks.append((mx, my))
        ed._overlays.append(overlay)
        self._mouse(ed, BUTTON1_PRESSED)
        assert overlay.clicks == [(10, 5)]

    def test_a_click_without_an_overlay_moves_the_document_cursor(self):
        ed = make_editor()
        ed.doc.view = MagicMock()
        self._mouse(ed, BUTTON1_PRESSED)
        ed.doc.view.click_to_cursor.assert_called_once_with(10, 5)

    @pytest.mark.parametrize('bstate', [BUTTON1_DOUBLE_CLICKED,
                                        BUTTON1_TRIPLE_CLICKED])
    def test_clicking_twice_in_a_row_still_counts_as_a_click(self, bstate):
        """ncurses hands two clicks inside its mouse interval over as one
        DOUBLE_CLICKED event with neither the press nor the click bit set — the
        second click on a button must not vanish because of it."""
        ed = make_editor()
        ed.doc.view = MagicMock()
        self._mouse(ed, bstate)
        ed.doc.view.click_to_cursor.assert_called_once_with(10, 5)

    def test_letting_the_button_go_is_not_a_click_of_its_own(self):
        """The press already did the work; the release that follows it must not
        do it a second time."""
        ed = make_editor()
        ed.doc.view = MagicMock()
        self._mouse(ed, BUTTON1_RELEASED)
        ed.doc.view.click_to_cursor.assert_not_called()


class TestTmuxPrefix:
    def test_trigger_arms_prefix_and_runs_nothing(self):
        ed = make_editor()
        calls = bind(ed, 'trigger_action', KEY_PREFIX_TRIGGER)
        ed._dispatch(CTRL_X)
        assert ed.keys.prefix_pending is True
        assert calls == []
        ed.stdscr.timeout.assert_called_with(1000)

    def test_prefix_combo_keeps_pfx_bit(self):
        # Ctrl+X Enter must dispatch code 42 (the code debug mode shows),
        # not fall back to the bare Enter code
        assert key_pfx(ord(ENTER)) == 42
        ed = make_editor()
        combo_calls = bind(ed, 'combo', key_pfx(ord(ENTER)))
        enter_calls = bind(ed, 'newline', K(ord(ENTER)))
        ed._dispatch(CTRL_X)
        ed._dispatch(ENTER)
        assert combo_calls == ['combo']
        assert enter_calls == []
        assert ed.keys.prefix_pending is False

    def test_remapped_prefix_combo(self):
        # --key-remap "42:457": Ctrl+X Enter acts as Alt+R
        ed = make_editor()
        calls = bind(ed, 'run_query', key_alt(ord('r')))
        ed.keys.remap_table[key_pfx(ord(ENTER))] = key_alt(ord('r'))
        ed._dispatch(CTRL_X)
        ed._dispatch(ENTER)
        assert calls == ['run_query']

    def test_the_combo_is_made_of_the_key_itself_not_of_its_remap(self):
        """Ctrl+X Tab is one combination with one code, whether or not Tab
        alone is remapped — it used to become Ctrl+X Shift+Tab."""
        ed = make_editor()
        own = bind(ed, 'own', key_pfx(ord('\t')))
        other = bind(ed, 'other', key_pfx(SHIFT_TAB))
        ed.keys.remap_table[K(ord('\t'))] = K(SHIFT_TAB)
        ed._dispatch(CTRL_X)
        ed._dispatch('\t')
        assert own == ['own'] and other == []

    def test_unbound_prefix_combo_is_swallowed(self):
        # Regression: an unbound combo must not collide with the unprefixed
        # key's action and must not insert the second key as text
        ed = make_editor()
        plain_calls = bind(ed, 'plain_a', K(ord('a')))
        ed._dispatch(CTRL_X)
        ed._dispatch('a')
        assert plain_calls == []
        ed.buf.insert_char.assert_not_called()

    def test_key_after_prefix_timeout_is_normal(self):
        # On timeout Editor.run() just disarms the prefix, so the next
        # key must dispatch unprefixed
        ed = make_editor()
        calls = bind(ed, 'newline', K(ord(ENTER)))
        ed._dispatch(CTRL_X)
        assert ed.keys.prefix_pending is True
        ed.keys.prefix_pending = False  # what run() does on timeout
        ed._dispatch(ENTER)
        assert calls == ['newline']


class TestDebugMode:
    """Ctrl+D shows the code of each key pressed — the number a --key-remap
    entry is written in."""

    @staticmethod
    def _editor():
        ed = make_editor()
        ed._dispatch('\x04')
        return ed

    def test_a_key_shows_its_code(self):
        ed = self._editor()
        ed._dispatch('\t')
        assert ed.renderer.debug_text == 'key=36 raw=9'

    def test_a_remapped_key_shows_its_own_code_and_what_it_acts_as(self):
        """It used to show only the target, so the number to put on the left
        of an entry could not be read off while the entry was in force."""
        ed = self._editor()
        ed.keys.remap_table[36] = 1412
        ed._dispatch('\t')
        assert ed.renderer.debug_text == 'key=36 raw=9 → 1412'

    def test_an_alt_combo(self):
        ed = self._editor()
        ed.stdscr.getch.side_effect = [ord('r'), -1]
        ed._dispatch('\x1b')
        assert ed.renderer.debug_text == 'key=457 raw=ALT 114'

    def test_alt_with_a_character_outside_ascii(self):
        """The character, not the first byte of its encoding (D1 for 'я')."""
        ed = self._editor()
        ed.stdscr.getch.side_effect = list('я'.encode()) + [-1]
        ed._dispatch('\x1b')
        assert ed.renderer.debug_text == f'key={key_text("я") | 1} raw=ALT TEXT 1103'

    def test_an_escape_sequence_is_not_taken_for_a_character(self):
        ed = self._editor()
        ed.stdscr.getch.side_effect = [ord(c) for c in '[3;3~'] + [-1]
        ed._dispatch('\x1b')
        assert ed.renderer.debug_text == f'key={key_csi(*"[3;3~")} raw=ALT {key_csi(*"[3;3~") >> 2}'

    def test_a_prefix_combo(self):
        ed = self._editor()
        ed._dispatch(CTRL_X)
        ed._dispatch(ENTER)
        assert ed.renderer.debug_text == 'key=42 raw=PFX 10'

    def test_a_remapped_prefix_combo(self):
        ed = self._editor()
        ed.keys.remap_table[42] = 457
        ed._dispatch(CTRL_X)
        ed._dispatch(ENTER)
        assert ed.renderer.debug_text == 'key=42 raw=PFX 10 → 457'

    def test_a_character_and_the_key_of_the_same_number_differ(self):
        ed = self._editor()
        ed._dispatch('ą')
        as_text = ed.renderer.debug_text
        ed._dispatch(261)
        as_key = ed.renderer.debug_text
        assert as_text == f'key={key_text("ą")} raw=TEXT 261'
        assert as_key == 'key=1044 raw=261'


class TestResize:
    """KEY_RESIZE is not a key the user pressed — the terminal changed size, or
    curses re-measured it on the way back from VisiData.  It reaches the
    renderer and nothing else: a widget over the document must not take it
    for a keystroke (the info popup used to close on it before it was read)."""

    def test_a_resize_does_not_close_the_info_popup(self):
        import curses
        ed = make_editor()
        ed.info_popup = MagicMock(active=True)
        ed._dispatch(curses.KEY_RESIZE)
        ed.info_popup.close.assert_not_called()
        ed.info_popup.handle_key.assert_not_called()
        ed.renderer.resize.assert_called_once()

    @pytest.mark.parametrize('widget', ['popup', 'running_popup'])
    def test_an_open_popup_never_sees_it(self, widget):
        import curses
        ed = make_editor()
        getattr(ed, widget).active = True
        ed._dispatch(curses.KEY_RESIZE)
        getattr(ed, widget).handle_key.assert_not_called()
        ed.renderer.resize.assert_called_once()

    def test_the_search_bar_never_sees_it(self):
        import curses
        ed = make_editor()
        ed.search.active = True
        ed._dispatch(curses.KEY_RESIZE)
        ed.search.handle_key.assert_not_called()
        ed.renderer.resize.assert_called_once()

    def test_a_pipeline_prompt_never_sees_it(self):
        import curses
        ed = make_editor()
        ed._ui_request = {'opened': True, 'kind': None}
        ed._handle_ui_request_key = MagicMock()
        ed._dispatch(curses.KEY_RESIZE)
        ed._handle_ui_request_key.assert_not_called()
        ed.renderer.resize.assert_called_once()

    def test_it_is_not_typed_into_the_document(self):
        import curses
        ed = make_editor()
        ed._handle_normal_key = MagicMock()
        ed._dispatch(curses.KEY_RESIZE)
        ed._handle_normal_key.assert_not_called()
        ed.renderer.resize.assert_called_once()

    def test_a_pre_hook_that_swallows_every_key_does_not_swallow_it(self):
        """The lock screen's pre-hook takes every key while it is up; the
        terminal must still be re-measured, or the editor comes back from the
        lock drawn at the old size."""
        import curses
        ed = make_editor()
        ed._dispatch_pre_hook = MagicMock(return_value=True)
        ed._dispatch(curses.KEY_RESIZE)
        ed._dispatch_pre_hook.assert_not_called()
        ed.renderer.resize.assert_called_once()
