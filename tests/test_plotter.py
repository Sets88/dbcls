"""Column selection for the `gp` chart (dbcls.vd_modules.vd_plotter).

Only the pure helpers are exercised: they decide which columns the chart is
built from and what the `gp` prompt opens on, and they touch nothing but the
column objects handed to them, so no VisiData sheet or plotext figure is
involved (both are MagicMocks under conftest anyway).
"""
from datetime import date, datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

from dbcls.vd_modules import vd_plotter
from dbcls.vd_modules.vd_plotter import (
    BAR_MARKER, BUCKET_KEYS, MIN_HEIGHT_FOR_RANGE, PLOT_STYLES, POINT_MARKER, TICK_GAP,
    CompletePlotColumn, CompletePlotStyle, _covered_bars, as_axis_time, classify_plot_columns,
    default_plot_columns, fix_plotext_time_labels, label_x_axis, number_ticks,
    parse_plot_columns, plot_column_names, plot_series, plot_sheet, plot_spec,
    resolve_plot_columns, resolve_plot_style, strip_bucket_marker, time_range_text,
    time_ticks)

#: What VisiData calls an untyped (anytype) column — `deduceType` only ever
#: names int and float, so this is what a timestamp column starts out as.
ANY = ''


class FakeCol:
    def __init__(self, name, typestr='str', keycol=0, hidden=False):
        self.name = name
        self.typestr = typestr
        self.keycol = keycol
        self.hidden = hidden

    def getValue(self, row):
        return row.get(self.name)


class FakeSheet:
    def __init__(self, *cols, rows=()):
        self.columns = list(cols)
        self.rows = list(rows)

    @property
    def visibleCols(self):
        return [c for c in self.columns if not c.hidden]

    @property
    def colsByName(self):
        return {c.name: c for c in self.columns}


def cols(*specs):
    return [FakeCol(name, typestr) for name, typestr in specs]


class TestParsePlotColumns:
    def test_splits_on_commas_and_strips_spaces(self):
        assert parse_plot_columns(' ts , action ,cnt ') == ['ts', 'action', 'cnt']

    def test_empty_items_are_dropped(self):
        assert parse_plot_columns('ts,,cnt,') == ['ts', 'cnt']
        assert parse_plot_columns('') == []
        assert parse_plot_columns('  ,  ') == []

    def test_bucket_marker_stays_on_the_token(self):
        assert parse_plot_columns('ts,*shard,cnt') == ['ts', '*shard', 'cnt']

    def test_strip_bucket_marker(self):
        assert strip_bucket_marker('*shard') == ('shard', True)
        assert strip_bucket_marker('* shard') == ('shard', True)
        assert strip_bucket_marker('shard') == ('shard', False)


class TestResolvePlotColumns:
    def test_resolves_by_name(self):
        ts, cnt = cols(('ts', 'datetime'), ('cnt', 'int'))
        sheet = FakeSheet(ts, cnt)
        assert resolve_plot_columns(sheet, ['cnt', 'ts']) == [cnt, ts]

    def test_unknown_name_is_an_error_naming_it(self):
        sheet = FakeSheet(*cols(('ts', 'datetime'), ('cnt', 'int')))
        with pytest.raises(Exception, match='no such column: nope'):
            resolve_plot_columns(sheet, ['ts', 'nope'])


class TestClassifyPlotColumns:
    def test_two_columns_are_a_single_line(self):
        c = cols(('ts', 'datetime'), ('cnt', 'int'))
        spec = classify_plot_columns(c, [False, False])
        assert spec.x_col is c[0]
        assert spec.bucket_col is None
        assert spec.y_cols == [c[1]]

    def test_non_numeric_middle_column_is_a_bucket(self):
        c = cols(('ts', 'datetime'), ('action', 'str'), ('cnt', 'int'))
        spec = classify_plot_columns(c, [False, False, False])
        assert spec.bucket_col is c[1]
        assert spec.y_cols == [c[2]]

    def test_all_numeric_tail_is_one_series_per_column(self):
        c = cols(('ts', 'datetime'), ('ok', 'int'), ('err', 'int'), ('total', 'float'))
        spec = classify_plot_columns(c, [False] * 4)
        assert spec.bucket_col is None
        assert spec.y_cols == c[1:]

    def test_marker_forces_a_numeric_bucket(self):
        c = cols(('ts', 'datetime'), ('shard', 'int'), ('cnt', 'int'))
        spec = classify_plot_columns(c, [False, True, False])
        assert spec.bucket_col is c[1]
        assert spec.y_cols == [c[2]]

    def test_bucket_with_several_value_columns_is_refused(self):
        c = cols(('ts', 'datetime'), ('action', 'str'), ('ok', 'int'), ('err', 'int'))
        with pytest.raises(Exception, match='exactly one value column'):
            classify_plot_columns(c, [False] * 4)

    def test_fewer_than_two_columns_is_refused(self):
        c = cols(('ts', 'datetime'))
        with pytest.raises(Exception, match='at least 2 columns'):
            classify_plot_columns(c, [False])

    def test_x_column_must_be_plottable(self):
        c = cols(('action', 'str'), ('cnt', 'int'))
        with pytest.raises(Exception, match='action: first column'):
            classify_plot_columns(c, [False, False])

    def test_value_column_must_be_a_number(self):
        c = cols(('ts', 'datetime'), ('action', 'str'), ('note', 'str'))
        with pytest.raises(Exception, match='note: value column'):
            classify_plot_columns(c, [False, False, False])

    def test_marker_on_the_x_column_is_refused(self):
        c = cols(('ts', 'datetime'), ('cnt', 'int'))
        with pytest.raises(Exception, match='the first column is the X axis'):
            classify_plot_columns(c, [True, False])

    def test_marker_must_sit_right_after_the_x_column(self):
        c = cols(('ts', 'datetime'), ('cnt', 'int'), ('shard', 'int'))
        with pytest.raises(Exception, match='right after the X column'):
            classify_plot_columns(c, [False, False, True])

    def test_two_markers_are_refused(self):
        c = cols(('ts', 'datetime'), ('shard', 'int'), ('cnt', 'int'))
        with pytest.raises(Exception, match='only one column'):
            classify_plot_columns(c, [False, True, True])

    def test_int_x_axis_is_allowed(self):
        # Charting against a numeric bucket (an hour number, an id) is as
        # valid as charting against a timestamp.
        c = cols(('hour', 'int'), ('cnt', 'int'))
        assert classify_plot_columns(c, [False, False]).x_col is c[0]

    def test_untyped_x_axis_is_allowed(self):
        # A timestamp straight out of a query is untyped until `@` is pressed;
        # what it holds is checked by plot_spec, not here.
        c = cols(('ts', ANY), ('cnt', 'int'))
        assert classify_plot_columns(c, [False, False]).x_col is c[0]


class TestPlotSpec:
    def test_resolves_names_and_honours_the_marker(self):
        sheet = FakeSheet(*cols(('ts', 'datetime'), ('shard', 'int'), ('cnt', 'int')))
        spec = plot_spec(sheet, ['ts', '*shard', 'cnt'])
        assert spec.bucket_col.name == 'shard'
        assert [c.name for c in spec.y_cols] == ['cnt']

    def test_untyped_x_column_holding_timestamps_is_accepted(self):
        sheet = FakeSheet(*cols(('ts', ANY), ('cnt', 'int')),
                          rows=[{'ts': datetime(2026, 9, 1), 'cnt': 1}])
        assert plot_spec(sheet, ['ts', 'cnt']).x_col.name == 'ts'

    def test_untyped_x_column_holding_labels_is_refused(self):
        sheet = FakeSheet(*cols(('action', ANY), ('cnt', 'int')),
                          rows=[{'action': 'read', 'cnt': 1}])
        with pytest.raises(Exception, match='action: first column'):
            plot_spec(sheet, ['action', 'cnt'])

    def test_untyped_x_column_on_an_empty_sheet_is_not_refused(self):
        # Nothing to sample says nothing about the column; let the chart open.
        sheet = FakeSheet(*cols(('ts', ANY), ('cnt', 'int')))
        assert plot_spec(sheet, ['ts', 'cnt']).x_col.name == 'ts'


class TestDefaultPlotColumns:
    def test_last_answer_for_this_sheet_wins(self):
        sheet = FakeSheet(FakeCol('ts', 'datetime', keycol=1), FakeCol('cnt', 'int', keycol=2))
        sheet._plot_cols = 'ts,action,cnt'
        assert default_plot_columns(sheet) == 'ts,action,cnt'

    def test_key_columns_come_next_in_key_order(self):
        sheet = FakeSheet(FakeCol('cnt', 'int', keycol=2),
                          FakeCol('ts', 'datetime', keycol=1),
                          FakeCol('note', 'str'))
        assert default_plot_columns(sheet) == 'ts,cnt'

    def test_hidden_key_columns_are_ignored(self):
        sheet = FakeSheet(FakeCol('ts', 'datetime', keycol=1),
                          FakeCol('cnt', 'int', keycol=2, hidden=True),
                          FakeCol('n', 'int'))
        # Only `ts` is a usable key column, so the guess takes over.
        assert default_plot_columns(sheet) == 'ts,n'

    def test_guesses_first_x_and_last_number_without_key_columns(self):
        sheet = FakeSheet(*cols(('name', 'str'), ('ts', 'datetime'),
                                ('ok', 'int'), ('err', 'int')))
        assert default_plot_columns(sheet) == 'ts,err'

    def test_untyped_timestamp_column_wins_the_x_axis_over_a_number(self):
        # The usual shape of a fresh query result: the timestamp is untyped,
        # the counts are not — charting `hour` against `cnt` would be backwards.
        sheet = FakeSheet(*cols(('ts', ANY), ('hour', 'int'), ('cnt', 'int')),
                          rows=[{'ts': datetime(2026, 9, 1), 'hour': 0, 'cnt': 7}])
        assert default_plot_columns(sheet) == 'ts,cnt'

    def test_untyped_label_column_is_not_taken_for_the_x_axis(self):
        sheet = FakeSheet(*cols(('action', ANY), ('hour', 'int'), ('cnt', 'int')),
                          rows=[{'action': 'read', 'hour': 0, 'cnt': 7}])
        assert default_plot_columns(sheet) == 'hour,cnt'

    def test_numeric_x_is_not_reused_as_the_value(self):
        sheet = FakeSheet(*cols(('name', 'str'), ('cnt', 'int')))
        assert default_plot_columns(sheet) == ''

    def test_nothing_to_guess_gives_an_empty_prompt(self):
        sheet = FakeSheet(*cols(('name', 'str'), ('note', 'str')))
        assert default_plot_columns(sheet) == ''


class TestCompletePlotColumn:
    NAMES = ['ts', 'total', 'count', 'first name']

    def complete(self, text, state=0, names=None):
        return CompletePlotColumn(names or self.NAMES)(text, state)

    def test_completes_the_name_after_the_last_comma(self):
        assert self.complete('ts,cou') == 'ts,count'

    def test_keeps_the_space_typed_after_the_comma(self):
        assert self.complete('ts, cou') == 'ts, count'

    def test_ignores_case_and_completes_names_with_spaces(self):
        assert self.complete('ts,FIR') == 'ts,first name'

    def test_an_empty_name_cycles_through_the_sheet_columns(self):
        got = [self.complete('ts,', n) for n in range(len(self.NAMES))]
        assert got == ['ts,' + name for name in self.NAMES]

    def test_the_first_name_is_completed_too(self):
        assert self.complete('t', 1) == 'total'

    def test_the_bucket_marker_is_kept(self):
        assert self.complete('ts,*to') == 'ts,*total'

    def test_no_match_leaves_the_text_alone(self):
        assert self.complete('ts,zz') == 'ts,zz'

    def test_a_bucket_size_is_not_a_column(self):
        assert self.complete('ts,60') == 'ts,60'

    def test_the_menu_lists_the_same_names_tab_walks(self):
        completer = CompletePlotColumn(self.NAMES)
        assert completer.matches('ts,') == self.NAMES
        assert completer.matches('ts, t') == ['ts', 'total']
        assert completer.matches('ts,*t') == ['ts', 'total']   # past the marker
        assert completer.matches('ts,zz') == []


class TestPlotColumnNames:
    def test_offers_the_visible_columns(self):
        sheet = FakeSheet(FakeCol('ts', 'datetime'), FakeCol('cnt', 'int'),
                          FakeCol('note', 'str', hidden=True))
        assert plot_column_names(sheet) == ['ts', 'cnt']


class FakeVd:
    """The two VisiData calls plot_sheet makes; `vd` reaches it as the
    argument @VisiData.api binds, so nothing has to be patched."""

    def __init__(self, answer):
        self.answer = answer
        self.kwargs = {}
        self.pushed = None

    def input(self, prompt, **kwargs):
        self.kwargs = kwargs
        return self.answer

    def push(self, sheet):
        self.pushed = sheet


class TestPlotPrompt:
    def test_the_prompt_completes_with_the_sheets_columns(self):
        sheet = FakeSheet(FakeCol('ts', 'datetime'), FakeCol('cnt', 'int'),
                          rows=[{'ts': datetime(2024, 1, 1), 'cnt': 1}])
        # an empty answer ends plot_sheet right after the prompt, which is
        # all this test is about (the chart itself needs a real VisiData)
        fake_vd = FakeVd('')

        plot_sheet(fake_vd, sheet)

        completer = fake_vd.kwargs['completer']
        assert isinstance(completer, CompletePlotColumn)
        assert completer('ts,c', 0) == 'ts,cnt'


class TestSeriesToggleKeys:
    """The legend numbers the series; the digit row toggles them by number."""

    def test_digits_then_shifted_digits_cover_series_1_to_20(self):
        # 1-9, 0 for the 10th, then the same keys with Shift for 11-20
        assert dict(enumerate(BUCKET_KEYS, start=1)) == {
            1: '1', 2: '2', 3: '3', 4: '4', 5: '5',
            6: '6', 7: '7', 8: '8', 9: '9', 10: '0',
            11: '!', 12: '@', 13: '#', 14: '$', 15: '%',
            16: '^', 17: '&', 18: '*', 19: '(', 20: ')',
        }


class TestPlotStyleNames:
    def test_a_style_names_itself(self):
        assert [resolve_plot_style(name) for name in PLOT_STYLES] == list(PLOT_STYLES)

    def test_case_and_spaces_do_not_matter(self):
        assert resolve_plot_style('  Bars ') == 'bars'

    def test_the_start_of_one_style_is_enough(self):
        assert resolve_plot_style('bar') == 'bars'
        assert resolve_plot_style('p') == 'points'
        assert resolve_plot_style('linep') == 'linepoints'

    def test_line_is_itself_although_linepoints_starts_with_it(self):
        assert resolve_plot_style('line') == 'line'

    def test_the_start_of_two_styles_is_refused(self):
        with pytest.raises(Exception, match='unknown chart style: li'):
            resolve_plot_style('li')

    def test_an_unknown_name_is_refused_with_the_list(self):
        with pytest.raises(Exception, match='line, linepoints, points, bars'):
            resolve_plot_style('pie')

    def test_the_prompt_completes_the_whole_answer(self):
        completer = CompletePlotStyle(PLOT_STYLES)
        assert completer('b', 0) == 'bars'
        assert completer.matches('li') == ['line', 'linepoints']


@pytest.fixture
def figure(monkeypatch):
    """A stand-in for plotext that keeps what was drawn on it."""
    fake = MagicMock()
    monkeypatch.setattr(vd_plotter, 'plt', fake)
    return fake


def drawn(calls):
    """``[(xs, ys, kwargs), …]`` of the recorded plot()/scatter() calls."""
    return [(call.args[0], call.args[1], call.kwargs) for call in calls]


SIDE = {'xside': 'lower', 'yside': 'left'}


class TestPlotSeries:
    A = ([1, 2], [5, 7], {'label': '(1) a', 'color': 1})
    B = ([1, 2], [9, 3], {'label': '(2) b', 'color': 2})

    def test_line_is_one_plot_per_series_and_nothing_else(self, figure):
        plot_series('line', [self.A, self.B])
        assert drawn(figure.plot.call_args_list) == [
            ([1, 2], [5, 7], {**SIDE, 'label': '(1) a', 'color': 1}),
            ([1, 2], [9, 3], {**SIDE, 'label': '(2) b', 'color': 2})]
        assert not figure.scatter.called
        assert not figure.ylim.called

    def test_linepoints_marks_the_points_in_the_colour_of_the_line(self, figure):
        plot_series('linepoints', [self.A])
        assert len(figure.plot.call_args_list) == 1
        # no label on the markers: the line already has the legend entry
        assert drawn(figure.scatter.call_args_list) == [
            ([1, 2], [5, 7], {**SIDE, 'marker': POINT_MARKER, 'color': 1})]

    def test_points_draws_no_line(self, figure):
        plot_series('points', [self.A])
        assert not figure.plot.called
        assert drawn(figure.scatter.call_args_list) == [
            ([1, 2], [5, 7], {**SIDE, 'marker': POINT_MARKER, 'label': '(1) a', 'color': 1})]

    def test_a_lone_series_has_neither_label_nor_colour(self, figure):
        for style in PLOT_STYLES:
            figure.reset_mock()
            plot_series(style, [([1, 2], [5, 7], {})])
            for call in figure.plot.call_args_list + figure.scatter.call_args_list:
                assert 'label' not in call.kwargs and 'color' not in call.kwargs, style

    def test_bars_are_filled_down_to_the_x_axis(self, figure):
        plot_series('bars', [([1, 2], [5, 7], {})])
        assert not figure.plot.called
        assert drawn(figure.scatter.call_args_list) == [
            ([1, 2], [5, 7], {**SIDE, 'marker': BAR_MARKER, 'fillx': True})]

    def test_bars_start_the_axis_at_zero(self, figure):
        # left alone plotext starts the axis at the smallest value, and that
        # value's bar has no length
        plot_series('bars', [([1, 2], [5, 7], {})])
        figure.ylim.assert_called_once_with(0, None)

    def test_bars_below_zero_end_the_axis_at_zero(self, figure):
        plot_series('bars', [([1, 2], [-5, -7], {})])
        figure.ylim.assert_called_once_with(None, 0)

    def test_bars_on_both_sides_of_zero_leave_the_axis_alone(self, figure):
        plot_series('bars', [([1, 2], [-5, 7], {})])
        figure.ylim.assert_called_once_with(None, None)

    def test_bars_with_nothing_to_measure_set_no_limits(self, figure):
        plot_series('bars', [([1, 2], [None, None], {})])
        assert not figure.ylim.called

    def test_bars_sharing_an_x_are_drawn_again_shortest_last(self, figure):
        plot_series('bars', [self.A, self.B])
        calls = drawn(figure.scatter.call_args_list)
        # both series whole, with their legend entries...
        assert [c[2].get('label') for c in calls[:2]] == ['(1) a', '(2) b']
        # ...then what the second one covered or was about to: at x=1 `a` (5)
        # stands behind `b` (9), at x=2 `b` (3) in front of `a` (7)
        assert calls[2:] == [
            ([1], [5], {**SIDE, 'marker': BAR_MARKER, 'fillx': True, 'color': 1}),
            ([2], [3], {**SIDE, 'marker': BAR_MARKER, 'fillx': True, 'color': 2})]


class TestCoveredBars:
    def test_bars_on_their_own_x_need_nothing(self):
        assert _covered_bars([([1], [5], {}), ([2], [9], {})]) == []

    def test_every_bar_but_the_tallest_is_drawn_again_tallest_first(self):
        series = [([1], [2], {'color': 1}), ([1], [9], {'color': 2}), ([1], [5], {'color': 3})]
        assert _covered_bars(series) == [([1], [5], {'color': 3}), ([1], [2], {'color': 1})]

    def test_height_is_the_distance_from_zero(self):
        series = [([1], [-9], {'color': 1}), ([1], [-2], {'color': 2})]
        assert _covered_bars(series) == [([1], [-2], {'color': 2})]

    def test_two_rows_of_one_series_on_one_x_count_too(self):
        assert _covered_bars([([1, 1], [9, 4], {})]) == [([1], [4], {})]

    def test_what_is_not_a_number_is_left_out(self):
        assert _covered_bars([([1], [None], {}), ([1], [4], {})]) == []


class LocalClock:
    """plotext 5.3.2's date_class, as far as the bug goes: a string is read as
    UTC and written back through a zone three hours east of it."""
    time0 = 0
    zone = timezone(timedelta(hours=3))

    def date_form(self, input_form=None, output_form=None):
        pass

    def string_to_time(self, string, input_form=None, time0=None):
        return datetime.strptime(string, '%Y-%m-%d %H:%M:%S').replace(tzinfo=timezone.utc).timestamp()

    def datetime_to_string(self, value, output_form=None):
        return value.strftime('%Y-%m-%d %H:%M:%S')

    def time_to_string(self, time, output_form=None):
        return self.datetime_to_string(datetime.fromtimestamp(time + self.time0, self.zone), output_form)


class TestPlotextTimeLabels:
    TEXT = '2026-11-01 10:00:00'

    def test_a_clock_that_shifts_the_labels_is_fixed(self):
        clock_class = type('Clock', (LocalClock,), {})
        clock = clock_class()
        assert clock.time_to_string(clock.string_to_time(self.TEXT)) == '2026-11-01 13:00:00'

        assert fix_plotext_time_labels(clock_class) is True
        assert clock.time_to_string(clock.string_to_time(self.TEXT)) == self.TEXT

    def test_time0_is_still_honoured(self):
        # plotext counts from 1900, not from the epoch
        clock_class = type('Clock', (LocalClock,), {'time0': -3600.0})
        clock_class.string_to_time = lambda self, string, input_form=None, time0=None: (
            LocalClock.string_to_time(self, string) - self.time0)
        assert fix_plotext_time_labels(clock_class) is True
        clock = clock_class()
        assert clock.time_to_string(clock.string_to_time(self.TEXT)) == self.TEXT

    def test_a_clock_that_round_trips_is_left_alone(self):
        clock_class = type('Clock', (LocalClock,), {'zone': timezone.utc})
        original = clock_class.time_to_string
        assert fix_plotext_time_labels(clock_class) is False
        assert clock_class.time_to_string is original

    def test_a_clock_broken_some_other_way_is_put_back(self):
        clock_class = type('Clock', (LocalClock,), {})
        clock_class.string_to_time = lambda self, string, input_form=None, time0=None: 0.0
        original = clock_class.time_to_string
        assert fix_plotext_time_labels(clock_class) is False
        assert clock_class.time_to_string is original


def hourly(start, hours):
    return [start + timedelta(hours=h) for h in range(hours + 1)]


def side_by_side(labels, width):
    """Whether *labels* fit an axis *width* cells wide, the gap between them
    included."""
    return len(labels) * (max(map(len, labels)) + TICK_GAP) - TICK_GAP <= width


class TestTimeTicks:
    T0 = datetime(2026, 11, 1, 10)

    def test_a_day_of_hours_is_ticked_on_the_hour_with_the_clock_alone(self):
        ticks, labels = time_ticks(hourly(self.T0, 8), 120)
        assert ticks == hourly(self.T0, 8)
        assert labels == ['10:00', '11:00', '12:00', '13:00', '14:00', '15:00', '16:00', '17:00', '18:00']

    def test_a_narrower_axis_takes_a_longer_step(self):
        assert time_ticks(hourly(self.T0, 8), 60)[1] == ['10:00', '12:00', '14:00', '16:00', '18:00']
        assert time_ticks(hourly(self.T0, 8), 30)[1] == ['12:00', '15:00', '18:00']
        assert time_ticks(hourly(self.T0, 8), 14)[1] == ['12:00', '18:00']

    def test_the_wider_the_axis_the_more_labels_and_they_always_fit(self):
        times = hourly(self.T0, 8)
        counts = []
        for width in range(5, 300, 7):
            ticks, labels = time_ticks(times, width)
            assert len(ticks) == len(labels)
            if labels:
                assert side_by_side(labels, width), (width, labels)
            counts.append(len(labels))
        assert counts == sorted(counts)
        assert counts[0] < counts[len(counts) // 2] < counts[-1]

    def test_ticks_stand_on_round_times_whatever_the_measurements(self):
        times = [self.T0 + timedelta(seconds=s) for s in (3, 777, 4211, 9000, 20011, 33333)]
        ticks, labels = time_ticks(times, 120)
        assert labels == ['11:00', '12:00', '13:00', '14:00', '15:00', '16:00', '17:00', '18:00', '19:00']
        assert all(min(times) <= tick <= max(times) for tick in ticks)

    def test_steps_under_a_minute_show_the_seconds(self):
        times = [self.T0 + timedelta(seconds=s) for s in range(60)]
        assert time_ticks(times, 60)[1] == ['10:00:00', '10:00:15', '10:00:30', '10:00:45']

    def test_past_midnight_the_day_is_named_but_not_the_year(self):
        ticks, labels = time_ticks(hourly(datetime(2026, 12, 31, 20), 8), 80)
        assert labels == ['12-31 20:00', '12-31 22:00', '01-01 00:00', '01-01 02:00', '01-01 04:00']

    def test_days_are_month_and_day_within_a_year(self):
        times = [datetime(2026, 11, 1) + timedelta(days=d) for d in range(30)]
        assert time_ticks(times, 60)[1] == ['11-02', '11-09', '11-16', '11-23', '11-30']
        # weekly ticks stand on Mondays
        assert all(tick.weekday() == 0 for tick in time_ticks(times, 60)[0])

    def test_days_across_a_new_year_carry_the_year(self):
        times = [datetime(2026, 12, 25) + timedelta(days=d) for d in range(14)]
        labels = time_ticks(times, 80)[1]
        assert labels[0].startswith('2026-12-') and labels[-1].startswith('2027-01-')

    def test_months_and_years(self):
        times = [datetime(2026, 1, 1), datetime(2027, 2, 4)]
        assert time_ticks(times, 78)[1] == ['2026-01', '2026-03', '2026-05', '2026-07', '2026-09', '2026-11', '2027-01']
        times = [datetime(2015, 3, 7, 5), datetime(2027, 2, 2, 5)]
        assert time_ticks(times, 60)[1] == ['2016', '2018', '2020', '2022', '2024', '2026']
        assert all((tick.month, tick.day, tick.hour) == (1, 1, 0) for tick in time_ticks(times, 60)[0])

    def test_one_moment_is_one_label(self):
        assert time_ticks([self.T0], 80) == ([self.T0], ['10:00:00'])
        assert time_ticks([datetime(2026, 11, 1)], 80) == ([datetime(2026, 11, 1)], ['2026-11-01'])

    def test_a_stretch_shorter_than_the_room_for_two_labels_has_its_start(self):
        assert time_ticks(hourly(self.T0, 8), 9) == ([self.T0], ['10:00:00'])

    def test_no_room_no_labels(self):
        assert time_ticks(hourly(self.T0, 8), 3) == ([], [])
        assert time_ticks(hourly(self.T0, 8), -5) == ([], [])
        assert time_ticks([], 80) == ([], [])

    def test_centuries_of_data_do_not_take_forever(self):
        ticks, labels = time_ticks([datetime(1, 1, 1), datetime(9999, 12, 31, 23, 59, 59)], 100)
        assert 1 < len(ticks) <= 100 and side_by_side(labels, 100)

    def test_times_before_1970_are_ticked_like_any_other(self):
        ticks, labels = time_ticks(hourly(datetime(1969, 7, 20, 20), 4), 60)
        assert labels == ['07-20 20:00', '07-20 22:00', '07-21 00:00']
        assert ticks[0] == datetime(1969, 7, 20, 20)


class TestAxisTime:
    def test_a_date_is_its_midnight(self):
        assert as_axis_time(date(2026, 11, 1)) == datetime(2026, 11, 1)

    def test_a_zoned_time_keeps_the_clock_it_shows(self):
        tokyo = timezone(timedelta(hours=9))
        assert as_axis_time(datetime(2026, 11, 1, 10, tzinfo=tokyo)) == datetime(2026, 11, 1, 10)

    def test_fractions_of_a_second_are_dropped_as_the_chart_drops_them(self):
        assert as_axis_time(datetime(2026, 11, 1, 10, 0, 0, 999999)) == datetime(2026, 11, 1, 10)


class TestTimeRangeText:
    T0 = datetime(2026, 11, 1, 10)

    def test_within_a_day_the_date_is_said_once(self):
        assert time_range_text(hourly(self.T0, 8)) == '2026-11-01 10:00:00 — 18:00:00'

    def test_across_days_both_ends_in_full(self):
        assert time_range_text(hourly(self.T0, 30)) == '2026-11-01 10:00:00 — 2026-11-02 16:00:00'

    def test_dates_alone_when_every_time_is_a_midnight(self):
        days = [datetime(2026, 11, 1) + timedelta(days=d) for d in range(30)]
        assert time_range_text(days) == '2026-11-01 — 2026-11-30'
        # one measurement off midnight and the clock matters
        assert time_range_text(days + [datetime(2026, 11, 30, 6)]) == '2026-11-01 00:00:00 — 2026-11-30 06:00:00'

    def test_one_moment(self):
        assert time_range_text([self.T0]) == '2026-11-01 10:00:00'
        assert time_range_text([datetime(2026, 11, 1)]) == '2026-11-01'

    def test_nothing_charted(self):
        assert time_range_text([]) == ''


class TestNumberTicks:
    def test_whole_numbers_are_ticked_at_whole_numbers(self):
        assert number_ticks(list(range(8)), 120) == (list(range(8)), ['0', '1', '2', '3', '4', '5', '6', '7'])

    def test_a_narrower_axis_takes_a_longer_step(self):
        assert number_ticks(list(range(8)), 30)[1] == ['0', '2', '4', '6']
        assert number_ticks(list(range(8)), 8)[1] == ['0', '5']

    def test_steps_are_1_2_5_times_a_power_of_ten(self):
        ticks, labels = number_ticks([1000, 250000], 120)
        assert labels[:3] == ['20000', '40000', '60000'] and labels[-1] == '240000'

    def test_fractions_keep_the_digits_the_step_needs(self):
        values = [i / 10 for i in range(1, 10)]
        assert number_ticks(values, 140)[1] == ['0.10', '0.15', '0.20', '0.25', '0.30', '0.35', '0.40', '0.45', '0.50',
                                                '0.55', '0.60', '0.65', '0.70', '0.75', '0.80', '0.85', '0.90']
        assert number_ticks(values, 60)[1] == ['0.1', '0.2', '0.3', '0.4', '0.5', '0.6', '0.7', '0.8', '0.9']

    def test_a_tick_is_not_a_sum_of_rounding_errors(self):
        ticks, labels = number_ticks([0.1, 0.9], 60)
        assert ticks == [0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9]

    def test_floats_over_a_wide_stretch_are_ticked_at_whole_numbers(self):
        assert number_ticks([-3.5, 12.25], 60)[1] == ['-2', '0', '2', '4', '6', '8', '10', '12']

    def test_the_labels_always_fit(self):
        for values in ([0, 7], [1000, 250000], [0.1, 0.9], [-3.5, 12.25], [10 ** 9, 5 * 10 ** 9], [1e-7, 3e-7]):
            for width in range(4, 200, 9):
                ticks, labels = number_ticks(values, width)
                assert len(ticks) == len(labels)
                if labels:
                    assert side_by_side(labels, width), (values, width, labels)
                    assert all(min(values) <= tick <= max(values) for tick in ticks)

    def test_one_value_is_one_label(self):
        assert number_ticks([5, 5], 80) == ([5], ['5'])
        assert number_ticks([2.5], 80) == ([2.5], ['2.5'])

    def test_nothing_charted_or_no_room(self):
        assert number_ticks([], 80) == ([], [])
        assert number_ticks([0, 7], 0) == ([], [])


class TestLabelXAxis:
    T0 = datetime(2026, 11, 1, 10)

    def test_times_get_their_ticks_as_plotext_reads_them_and_the_range_below(self, figure):
        label_x_axis(hourly(self.T0, 8), [1, 2], 66, 10)
        ticks, labels = figure.xticks.call_args.args
        assert ticks[0] == '2026-11-01 10:00:00' and ticks[-1] == '2026-11-01 18:00:00'
        assert labels == ['10:00', '12:00', '14:00', '16:00', '18:00']
        figure.xlabel.assert_called_once_with('2026-11-01 10:00:00 — 18:00:00')

    def test_dates_and_zoned_times_are_times_too(self, figure):
        tokyo = timezone(timedelta(hours=9))
        label_x_axis([date(2026, 11, 1), date(2026, 11, 30)], [1], 66, 10)
        assert figure.xticks.call_args.args[1][0] == '11-02'
        label_x_axis([self.T0.replace(tzinfo=tokyo), (self.T0 + timedelta(hours=8)).replace(tzinfo=tokyo)], [1], 66, 10)
        assert figure.xticks.call_args.args[1] == ['10:00', '12:00', '14:00', '16:00', '18:00']

    def test_a_low_chart_keeps_its_rows_for_the_chart(self, figure):
        label_x_axis(hourly(self.T0, 8), [1, 2], 66, MIN_HEIGHT_FOR_RANGE - 1)
        figure.xticks.assert_called_once()
        figure.xlabel.assert_not_called()

    def test_the_room_is_what_the_y_labels_leave(self, figure):
        label_x_axis(hourly(self.T0, 8), [1, 2], 82, 10)
        beside_short_labels = figure.xticks.call_args.args[1]
        label_x_axis(hourly(self.T0, 8), [1, 123456789012345678], 82, 10)
        assert len(figure.xticks.call_args.args[1]) < len(beside_short_labels)

    def test_numbers_get_ticks_and_no_range_line(self, figure):
        label_x_axis([0, 1, 2, 3, 4, 5, 6, 7], [1, 2], 40, 10)
        figure.xticks.assert_called_once_with([0, 2, 4, 6], ['0', '2', '4', '6'])
        figure.xlabel.assert_not_called()

    def test_anything_else_is_left_to_plotext(self, figure):
        for xs in (['2026-11-01 10:00:00', '2026-11-01 11:00:00'], [self.T0, 5], [None, 5], [True, False], []):
            label_x_axis(xs, [1, 2], 66, 10)
        figure.xticks.assert_not_called()
        figure.xlabel.assert_not_called()

    def test_no_values_up_the_side_is_no_obstacle(self, figure):
        label_x_axis([0, 7], [None, 'x'], 40, 10)
        figure.xticks.assert_called_once()
