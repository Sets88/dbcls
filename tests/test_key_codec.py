"""KeyCodec on its own — the five steps between curses and a bound command.

This used to be four methods on EditorShell, reachable only by dispatching a
key through the whole shell.  Testing it directly is the point of having pulled
it out: the escape-sequence packing and the prefix state machine are the two
places key handling actually goes wrong, and neither needs a screen.
"""
import curses
from unittest.mock import MagicMock

import pytest

from dbcls.editor import (
    KEY_ESC_BIT,
    KEY_PREFIX_BIT,
    KEY_TEXT,
    SHIFT_SEQUENCES,
    K,
    KeyCodec,
    TEXT_EDIT_BINDINGS,
    WORD_LEFT_KEYS,
    WORD_RIGHT_KEYS,
    Fn,
    key_alt,
    key_char,
    key_csi,
    key_pfx,
    key_text,
)


@pytest.fixture
def codec():
    return KeyCodec(MagicMock(), idle_timeout_ms=50)


class TestNormalize:
    def test_a_one_character_string_becomes_its_ordinal(self, codec):
        assert codec.normalize('a') == ord('a')

    def test_a_control_character_becomes_its_ordinal_too(self, codec):
        """get_wch() hands control characters over as str as well — that is the
        whole reason this step exists."""
        assert codec.normalize('\x18') == 0x18

    def test_an_int_passes_through(self, codec):
        assert codec.normalize(curses.KEY_UP) == curses.KEY_UP

    def test_a_longer_string_passes_through(self, codec):
        assert codec.normalize('ab') == 'ab'

    def test_a_character_in_the_key_codes_range_is_marked(self, codec):
        """'ą' is 261 and so is KEY_RIGHT; this is the last step that can
        still tell which of the two it was handed."""
        assert codec.normalize('ą') == 261 | KEY_TEXT
        assert codec.normalize(261) == 261

    def test_latin_1_is_left_as_its_ordinal(self, codec):
        """No key code lives below KEY_MIN, and `®` keeps the code the docs
        give for it."""
        assert codec.normalize('®') == 174
        assert codec.encode(codec.normalize('®')) == 696


class TestTextCodes:
    def test_key_text_is_what_the_codec_makes_of_a_typed_character(self, codec):
        for ch in 'a®ąя†😀':
            assert codec.decode(ch) == key_text(ch)

    def test_key_char_reads_the_character_back(self):
        for ch in 'a®ąя†😀':
            assert key_char(key_text(ch)) == ch

    def test_a_key_code_types_nothing(self):
        for code in (257, 261, 263, 269, 409, 511, 537, 600):
            assert key_char(K(code)) == ''

    def test_a_control_character_types_nothing(self):
        for code in (0, 9, 10, 27, 127):
            assert key_char(K(code)) == ''

    def test_a_combination_types_nothing(self):
        assert key_char(key_alt(ord('a'))) == ''
        assert key_char(key_pfx(ord('a'))) == ''
        assert key_char(key_text('я') | KEY_PREFIX_BIT) == ''
        assert key_char(key_csi('[', '1', ';', '5', 'A')) == ''

    def test_a_character_never_shares_a_code_with_a_key(self):
        keys = {K(code) for code in range(0o401, 0o1777)}
        assert not keys & {key_text(chr(code)) for code in range(0o401, 0o1777)}


class TestResolve:
    def test_a_key_that_is_not_esc_passes_through(self, codec):
        assert codec.resolve(ord('a')) == ord('a')

    def test_a_bare_esc_stays_esc(self, codec):
        codec.stdscr.getch.return_value = -1
        assert codec.resolve(27) == 27

    def test_alt_plus_letter_packs_into_one_value(self, codec):
        codec.stdscr.getch.side_effect = [ord('b'), -1]
        assert codec.resolve(27) == ('alt', ord('b'))

    def test_a_csi_sequence_packs_eight_bits_per_byte(self, codec):
        # Esc [ 1 ; 6 C — Ctrl+Shift+Right
        codec.stdscr.getch.side_effect = [ord('['), ord('1'), ord(';'), ord('6'), ord('C')]
        _tag, packed = codec.resolve(27)
        expected = 0
        for b in b'[1;6C':
            expected = (expected << 8) | b
        assert packed == expected

    def test_it_stops_at_the_alphabetic_terminator(self, codec):
        """A CSI sequence ends at its final byte; whatever the user typed next
        must be left in the queue for the following read."""
        codec.stdscr.getch.side_effect = [ord('['), ord('A'), ord('x')]
        codec.resolve(27)
        assert codec.stdscr.getch.call_count == 2

    def test_the_read_timeout_is_put_back_afterwards(self, codec):
        codec.stdscr.getch.return_value = -1
        codec.resolve(27)
        assert codec.stdscr.timeout.call_args_list[0].args == (codec.ESCAPE_TIMEOUT_MS,)
        assert codec.stdscr.timeout.call_args_list[-1].args == (50,)


class TestAltCharacter:
    """Alt + a character outside ASCII: getch() hands its UTF-8 bytes over one
    at a time, and the first of them is a letter of Latin-1 — the loop stopped
    there, so Alt+я and Alt+с (D1 8F, D1 81) were both Alt+Ñ."""

    @staticmethod
    def _alt(codec, ch):
        codec.stdscr.getch.side_effect = list(ch.encode()) + [-1]
        return codec.decode('\x1b')

    def test_the_whole_character_is_read(self, codec):
        assert self._alt(codec, 'я') == key_alt(ord('я') | KEY_TEXT)
        assert codec.stdscr.getch.call_count == 2    # nothing left behind

    def test_two_letters_with_one_lead_byte_are_two_keys(self, codec):
        assert self._alt(codec, 'я') != self._alt(codec, 'с')

    @pytest.mark.parametrize('ch', ['é', 'д', '†', '😀'])
    def test_every_length_of_encoding(self, codec, ch):
        code = ord(ch)
        assert self._alt(codec, ch) == key_alt(code | KEY_TEXT if code >= curses.KEY_MIN else code)

    def test_latin_1_is_the_code_an_eight_bit_terminal_sends(self, codec):
        """Alt+é is C3 A9 from a UTF-8 terminal and the single byte E9 from a
        Latin-1 one: one key, one code."""
        codec.stdscr.getch.side_effect = [0xE9, -1]
        eight_bit = codec.decode('\x1b')
        assert self._alt(codec, 'é') == eight_bit == key_alt(0xE9)

    def test_it_is_not_alt_plus_the_key_of_the_same_number(self, codec):
        """'ă' is 259 and so is KEY_UP — Esc in front of which is Alt+Up."""
        codec.stdscr.getch.side_effect = [259, -1]
        alt_up = codec.decode('\x1b')
        assert alt_up == key_alt(259)
        assert self._alt(codec, 'ă') == key_alt(259 | KEY_TEXT)

    def test_it_types_nothing(self, codec):
        assert key_char(self._alt(codec, 'я')) == ''

    def test_a_lone_high_byte_stays_a_byte(self, codec):
        """A terminal that is not sending UTF-8 (KOI8-R: 'я' is D1 alone)."""
        codec.stdscr.getch.side_effect = [0xD1, -1]
        assert codec.decode('\x1b') == key_alt(0xD1)

    def test_a_byte_that_does_not_continue_it_goes_back(self, codec, monkeypatch):
        ungetch = MagicMock()
        monkeypatch.setattr(curses, 'ungetch', ungetch, raising=False)
        codec.stdscr.getch.side_effect = [0xD1, ord('x')]
        assert codec.decode('\x1b') == key_alt(0xD1)
        ungetch.assert_called_once_with(ord('x'))

    def test_a_csi_sequence_is_still_bytes(self, codec):
        codec.stdscr.getch.side_effect = [ord(c) for c in '[1;5A']
        assert codec.decode('\x1b') == key_csi(*'[1;5A')


@pytest.fixture
def terminfo(monkeypatch):
    """A terminfo entry to unfold against: ``{code: (name, sequence)}``, to be
    filled by the test.  Codes not in it are unknown to curses."""
    entry = {}

    def keyname(code):
        if code not in entry:
            raise ValueError('invalid key number')
        return entry[code][0]

    sequences = lambda name: next(
        (seq for known, seq in entry.values() if known == name.encode()), None)
    monkeypatch.setattr(curses, 'keyname', keyname)
    monkeypatch.setattr(curses, 'tigetstr', sequences, raising=False)
    return entry


class TestUnfold:
    """Modified cursor keys are numbered by terminfo, differently in every
    entry; resolve() hands them on as the escape sequence instead."""

    def test_an_extended_code_becomes_its_escape_sequence(self, codec, terminfo):
        terminfo[580] = (b'kUP3', b'\x1b[1;3A')
        assert codec.encode(codec.resolve(580)) == key_csi('[', '1', ';', '3', 'A')

    def test_the_number_does_not_matter(self, codec, terminfo):
        """The same key under two terminfo entries: Ghostty before and after
        1.4 had Alt+Down at 537 and 539."""
        terminfo[537] = (b'kDC7', b'\x1b[3;7~')
        terminfo[539] = (b'kDN3', b'\x1b[1;3B')
        alt_down = key_csi('[', '1', ';', '3', 'B')
        assert codec.decode(539) == alt_down
        assert codec.decode(537) != alt_down

    def test_it_is_the_value_the_raw_sequence_resolves_to(self, codec, terminfo):
        """A terminal whose entry does not list the key sends the same bytes,
        and resolve() packs them itself: one binding covers both."""
        terminfo[546] = (b'kEND5', b'\x1b[1;5F')
        codec.stdscr.getch.side_effect = [ord(c) for c in '[1;5F']
        assert codec.resolve(27) == codec.resolve(546)

    def test_a_sequence_ending_in_a_tilde(self, codec, terminfo):
        terminfo[533] = (b'kDC3', b'\x1b[3;3~')
        assert codec.decode(533) == key_csi('[', '3', ';', '3', '~')

    def test_a_curses_constant_is_left_alone(self, codec, terminfo):
        terminfo[259] = (b'KEY_UP', b'\x1bOA')
        assert codec.resolve(259) == 259

    def test_a_typed_character_of_the_same_number_is_left_alone(self, codec, terminfo):
        """'ș' is 537 — kHOM5 under xterm-256color.  Typed (or pasted), it
        jumped to the start of the file."""
        terminfo[537] = (b'kHOM5', b'\x1b[1;5H')
        assert codec.decode('ș') == key_text('ș')
        assert codec.decode(537) == key_csi('[', '1', ';', '5', 'H')

    def test_a_code_curses_cannot_name_passes_through(self, codec, terminfo):
        assert codec.resolve(600) == 600

    def test_a_name_without_a_sequence_passes_through(self, codec, terminfo):
        terminfo[590] = (b'kxIN', None)
        assert codec.resolve(590) == 590

    def test_no_terminfo_at_all_passes_through(self, codec, monkeypatch):
        """PDCurses names its keys but has nothing to look a sequence up in."""
        monkeypatch.setattr(curses, 'keyname', lambda code: b'CTL_PAD5')
        monkeypatch.delattr(curses, 'tigetstr', raising=False)
        assert codec.resolve(600) == 600

    def test_terminfo_is_asked_once_per_code(self, codec, terminfo, monkeypatch):
        terminfo[580] = (b'kUP3', b'\x1b[1;3A')
        codec.resolve(580)
        monkeypatch.setattr(curses, 'keyname', MagicMock(side_effect=AssertionError))
        assert codec.resolve(580) == ('alt', key_csi('[', '1', ';', '3', 'A') >> 2)

    @pytest.mark.parametrize('fn, sequence', [
        (Fn.MOVE_UP_5, '[1;3A'),        # Alt+Up
        (Fn.MOVE_DOWN_5, '[1;3B'),      # Alt+Down
        (Fn.WORD_LEFT, '[1;5D'),        # Ctrl+Left
        (Fn.WORD_RIGHT, '[1;5C'),       # Ctrl+Right
        (Fn.SEL_WORD_LEFT, '[1;4D'),    # Shift+Alt+Left
        (Fn.SEL_WORD_RIGHT, '[1;4C'),   # Shift+Alt+Right
        (Fn.FILE_START, '[1;5H'),       # Ctrl+Home
        (Fn.FILE_END, '[1;5F'),         # Ctrl+End
        (Fn.DELETE_WORD_FWD, '[3;3~'),  # Alt+Del
    ])
    def test_the_modified_keys_are_bound_by_sequence(self, fn, sequence):
        keys = next(keys for name, keys, _desc, _label in TEXT_EDIT_BINDINGS if name == fn)
        assert key_csi(*sequence) in keys


class TestEscThenArrow:
    """Terminal.app ("Use Option as Meta key") and iTerm2 ("Esc+") send
    Alt+arrow as Esc in front of the plain arrow."""

    def test_esc_then_an_arrow_curses_read_is_alt_arrow(self, codec):
        """keypad mode: the arrow's own sequence is in terminfo, so curses
        hands it over already read (KEY_UP is 259)."""
        codec.stdscr.getch.side_effect = [259, -1]
        assert codec.encode(codec.resolve(27)) == key_alt(259)

    def test_esc_then_an_arrow_curses_did_not_read(self, codec):
        codec.stdscr.getch.side_effect = [27, ord('['), ord('A')]
        assert codec.encode(codec.resolve(27)) == key_csi(27, '[', 'A')

    @pytest.mark.parametrize('fn, arrow, final', [
        (Fn.MOVE_UP_5, curses.KEY_UP, 'A'),
        (Fn.MOVE_DOWN_5, curses.KEY_DOWN, 'B'),
        (Fn.WORD_LEFT, curses.KEY_LEFT, 'D'),
        (Fn.WORD_RIGHT, curses.KEY_RIGHT, 'C'),
    ])
    def test_both_forms_are_bound(self, fn, arrow, final):
        keys = next(keys for name, keys, _desc, _label in TEXT_EDIT_BINDINGS if name == fn)
        assert key_alt(arrow) in keys
        assert key_csi(27, '[', final) in keys

    def test_the_one_line_input_jumps_by_word_on_them_too(self):
        assert key_alt(curses.KEY_LEFT) in WORD_LEFT_KEYS
        assert key_csi(27, '[', 'D') in WORD_LEFT_KEYS
        assert key_alt(curses.KEY_RIGHT) in WORD_RIGHT_KEYS
        assert key_csi(27, '[', 'C') in WORD_RIGHT_KEYS


class TestEncode:
    def test_a_plain_key_shifts_left_by_two(self, codec):
        assert codec.encode(ord('p')) == K(ord('p'))

    def test_an_alt_key_sets_the_esc_bit(self, codec):
        assert codec.encode(('alt', ord('p'))) == key_alt(ord('p'))
        assert codec.encode(('alt', ord('p'))) & KEY_ESC_BIT

    def test_a_curses_constant_encodes_like_any_int(self, codec):
        assert codec.encode(curses.KEY_UP) == K(curses.KEY_UP)


class TestFold:
    """Shift + a cursor key has a curses constant, but arrives as its escape
    sequence where terminfo does not list it (tmux-256color, screen-256color):
    one key, one code."""

    def test_the_sequence_becomes_the_constant(self, codec):
        codec.stdscr.getch.side_effect = [ord(c) for c in '[1;2A']
        assert codec.decode('\x1b') == K(curses.KEY_SR)

    def test_every_shifted_key_is_covered(self):
        assert SHIFT_SEQUENCES == {
            key_csi(*'[1;2A'): K(curses.KEY_SR),
            key_csi(*'[1;2B'): K(curses.KEY_SF),
            key_csi(*'[1;2C'): K(curses.KEY_SRIGHT),
            key_csi(*'[1;2D'): K(curses.KEY_SLEFT),
            key_csi(*'[1;2H'): K(curses.KEY_SHOME),
            key_csi(*'[1;2F'): K(curses.KEY_SEND),
            key_csi(*'[2;2~'): K(curses.KEY_SIC),
            key_csi(*'[3;2~'): K(curses.KEY_SDC),
            key_csi(*'[5;2~'): K(curses.KEY_SPREVIOUS),
            key_csi(*'[6;2~'): K(curses.KEY_SNEXT),
        }

    def test_other_modifiers_stay_sequences(self, codec):
        codec.stdscr.getch.side_effect = [ord(c) for c in '[1;5A']
        assert codec.decode('\x1b') == key_csi(*'[1;5A')

    def test_the_fold_comes_before_the_remap(self, codec):
        """The table is written in the folded code — the one debug mode shows."""
        codec.add_remap(K(curses.KEY_SR), K(ord('q')))
        codec.stdscr.getch.side_effect = [ord(c) for c in '[1;2A']
        assert codec.decode('\x1b') == K(ord('q'))
        assert codec.pressed == K(curses.KEY_SR)


class TestRemap:
    def test_an_unmapped_key_is_itself(self, codec):
        assert codec.remap(K(ord('a'))) == K(ord('a'))

    def test_a_mapped_key_becomes_its_target(self, codec):
        codec.add_remap(K(ord('\t')), K(353))
        assert codec.remap(K(ord('\t'))) == K(353)

    def test_the_table_belongs_to_the_instance(self):
        """It was a class attribute, so one shell's remaps reached every other
        one in the process — and outlived it."""
        first, second = KeyCodec(MagicMock()), KeyCodec(MagicMock())
        first.add_remap(K(ord('a')), K(ord('b')))
        assert second.remap(K(ord('a'))) == K(ord('a'))


class TestPrefix:
    def test_arming_waits_longer_than_a_tick(self, codec):
        codec.arm_prefix()
        assert codec.prefix_pending is True
        codec.stdscr.timeout.assert_called_with(codec.PREFIX_TIMEOUT_MS)

    def test_disarming_goes_back_to_the_tick_rate(self, codec):
        codec.arm_prefix()
        codec.disarm_prefix()
        assert codec.prefix_pending is False
        codec.stdscr.timeout.assert_called_with(50)

    def test_taking_the_prefix_tags_the_key_and_disarms(self, codec):
        codec.arm_prefix()
        assert codec.take_prefix(K(curses.KEY_RIGHT)) == key_pfx(curses.KEY_RIGHT)
        assert codec.prefix_pending is False

    def test_a_prefixed_key_keeps_its_bit_through_a_remap(self, codec):
        """The prefix bit survives remapping so a prefixed combination can
        never collide with the unprefixed key of the same code."""
        codec.add_remap(key_pfx(ord('r')), key_alt(ord('r')))
        codec.arm_prefix()
        assert codec.take_prefix(K(ord('r'))) == key_alt(ord('r'))

    def test_an_unmapped_prefixed_key_just_gets_the_bit(self, codec):
        codec.arm_prefix()
        assert codec.take_prefix(K(ord('r'))) & KEY_PREFIX_BIT

    def test_the_combination_is_the_key_pressed_from_then_on(self, codec):
        codec.add_remap(key_pfx(ord('r')), key_alt(ord('r')))
        codec.arm_prefix()
        codec.take_prefix(K(ord('r')))
        assert codec.pressed == key_pfx(ord('r'))


class TestDecode:
    def test_the_whole_chain_runs_in_order(self, codec):
        codec.stdscr.getch.side_effect = [ord('p'), -1]
        codec.add_remap(key_alt(ord('p')), K(ord('q')))
        # a str Esc → normalize → resolve reads 'p' → encode → fold → remap
        assert codec.decode('\x1b') == K(ord('q'))

    def test_the_key_s_own_code_is_kept(self, codec):
        """What debug mode shows and --key-remap names on its left: the code
        before the user's table."""
        codec.add_remap(K(ord('\t')), K(353))
        assert codec.decode('\t') == K(353)
        assert codec.pressed == K(ord('\t'))


class TestRenumbered:
    """A --key-remap entry written for the earlier key codes: the number it
    names no longer arrives, and the user is told what does."""

    def test_a_modified_cursor_key_is_its_sequence_now(self, codec, terminfo):
        terminfo[568] = (b'kUP5', b'\x1b[1;5A')
        assert codec.renumbered(K(568)) == key_csi(*'[1;5A')

    def test_a_character_carries_the_text_mark_now(self, codec, terminfo):
        assert codec.renumbered(K(ord('†'))) == key_text('†')

    def test_the_prefix_bit_is_kept(self, codec, terminfo):
        terminfo[568] = (b'kUP5', b'\x1b[1;5A')
        assert codec.renumbered(key_pfx(568)) == key_csi(*'[1;5A') | KEY_PREFIX_BIT
        assert codec.renumbered(key_pfx(ord('†'))) == key_text('†') | KEY_PREFIX_BIT

    @pytest.mark.parametrize('code', [
        K(ord('\t')),                # a control character
        K(ord('®')),                 # Latin-1: never renumbered
        K(353), K(261),              # curses constants
        key_alt(ord('r')),           # an Alt combo
        key_csi('[', '1', ';', '5', 'A'),
        key_pfx(ord('\n')),
    ])
    def test_a_code_that_still_arrives_is_left_alone(self, codec, terminfo, code):
        assert codec.renumbered(code) is None

    def test_a_code_in_the_new_numbering_is_left_alone(self, codec, terminfo):
        assert codec.renumbered(key_text('†')) is None

    def test_a_character_no_key_has_the_number_of(self, codec, monkeypatch):
        """ncurses has no key from 411 to KEY_MAX (511): 'ư' (432) can only
        have been the character."""
        monkeypatch.setattr(curses, 'keyname', lambda code: b'')
        assert codec.renumbered(K(ord('ư'))) == key_text('ư')

    def test_a_number_that_is_a_key_and_was_a_character_is_left_alone(self, codec, monkeypatch):
        """402 is KEY_SRIGHT and was 'ƒ'; 353 is Shift+Tab and was 'š'.  The
        entry still works for the key, and nothing says which it was for."""
        monkeypatch.setattr(curses, 'keyname',
                            lambda code: {402: b'KEY_SRIGHT', 353: b'KEY_BTAB'}.get(code, b''))
        assert codec.renumbered(K(402)) is None
        assert codec.renumbered(K(353)) is None

    def test_a_curses_that_cannot_be_asked_has_the_keys_of_its_own_range(self, codec, monkeypatch):
        monkeypatch.setattr(curses, 'keyname', MagicMock(side_effect=ValueError))
        assert codec.renumbered(K(432)) is None
        assert codec.renumbered(K(ord('†'))) == key_text('†')

    def test_a_key_curses_names_without_a_sequence_is_left_alone(self, codec, monkeypatch):
        """PDCurses: CTL_LEFT is 443 + offsets of its own, a real key with no
        terminfo behind it."""
        monkeypatch.setattr(curses, 'keyname', lambda code: b'CTL_PAD5')
        monkeypatch.delattr(curses, 'tigetstr', raising=False)
        assert codec.renumbered(K(600)) is None
