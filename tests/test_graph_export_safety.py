"""Exercise the real exporter function with a bounded fake canvas."""
import ast
import io
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from tle.util import plot_safety


@pytest.fixture
def exporter():
    path = Path(__file__).resolve().parents[1] / 'tle/util/graph_common.py'
    tree = ast.parse(path.read_text())
    func = next(node for node in tree.body
                if isinstance(node, ast.FunctionDef)
                and node.name == 'get_current_figure_as_file')
    bounds = SimpleNamespace(width=7, height=4)
    bounds.padded = lambda padding: bounds
    fig = SimpleNamespace(
        dpi=100, canvas=SimpleNamespace(draw=Mock(), get_renderer=Mock()),
        get_tightbbox=Mock(return_value=bounds), savefig=Mock())
    figure = SimpleNamespace(
        gcf=lambda: fig, close=Mock(),
        gca=lambda: SimpleNamespace(get_facecolor=lambda: '#fff'))
    files = []

    def make_file(stream, **kwargs):
        result = SimpleNamespace(fp=stream, **kwargs)
        files.append(result)
        return result

    namespace = {
        'io': io, 'plt': figure,
        'discord': SimpleNamespace(File=make_file),
        'check_pixels': plot_safety.check_pixels, 'validate_figure': Mock(),
    }
    exec(compile(ast.Module(body=[func], type_ignores=[]), str(path), 'exec'), namespace)
    return SimpleNamespace(
        call=namespace[func.name], fig=fig, plt=figure,
        bounds=bounds, namespace=namespace, files=files)


def test_success_closes_figure_and_returns_open_png_buffer(exporter):
    def save(stream, **kwargs):
        stream.write(b'png contents')

    exporter.fig.savefig.side_effect = save
    result = exporter.call()
    assert result.fp.read() == b'png contents'
    exporter.plt.close.assert_called_once_with(exporter.fig)
    result.fp.close()


def test_oversized_tight_legend_is_rejected_before_savefig(exporter):
    exporter.bounds.width = 10_000
    with pytest.raises(plot_safety.PlotSafetyError, match='dimensions'):
        exporter.call()
    exporter.fig.savefig.assert_not_called()
    exporter.plt.close.assert_called_once_with(exporter.fig)


@pytest.mark.parametrize('stage', ['validate_figure', 'draw', 'savefig'])
def test_failures_close_figures_and_output_buffers(exporter, stage):
    buffers = []

    def new_buffer():
        buffer = io.BytesIO()
        buffers.append(buffer)
        return buffer

    exporter.namespace['io'] = SimpleNamespace(BytesIO=new_buffer)
    failing = (exporter.namespace['validate_figure'] if stage == 'validate_figure'
               else exporter.fig.canvas.draw if stage == 'draw'
               else exporter.fig.savefig)
    failing.side_effect = RuntimeError('render failure')
    with pytest.raises(RuntimeError, match='render failure'):
        exporter.call()
    exporter.plt.close.assert_called_once_with(exporter.fig)
    assert buffers[0].closed
