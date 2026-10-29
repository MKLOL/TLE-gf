import io
import discord
import matplotlib.font_manager
import matplotlib
matplotlib.use('agg') # Explicitly set the backend to avoid issues

from tle import constants
from matplotlib import pyplot as plt
from matplotlib import rcParams
from cycler import cycler
from tle.util.plot_safety import check_pixels, validate_figure

rating_color_cycler = cycler('color', ['#5d4dff',
                                       '#009ccc',
                                       '#00ba6a',
                                       '#b99d27',
                                       '#cb2aff'])

fontprop = matplotlib.font_manager.FontProperties(fname=constants.NOTO_SANS_CJK_REGULAR_FONT_PATH)


# String wrapper to avoid the underscore behavior in legends
#
# In legends, matplotlib ignores labels that begin with _
# https://matplotlib.org/api/pyplot_api.html#matplotlib.pyplot.legend
# However, this check is only done for actual string objects.
class StrWrap:
    def __init__(self, s):
        self.string = s
    def __str__(self):
        return self.string

def get_current_figure_as_file():
    fig = plt.gcf()
    output = io.BytesIO()
    try:
        validate_figure(fig)
        # Measure the tight output only after checking the original canvas.
        # A large external legend can otherwise expand a small figure into
        # an enormous raster during savefig(bbox_inches='tight').
        fig.canvas.draw()
        bounds = fig.get_tightbbox(fig.canvas.get_renderer()).padded(0.25)
        check_pixels(bounds.width * fig.dpi, bounds.height * fig.dpi)
        fig.savefig(output, facecolor=plt.gca().get_facecolor(),
                    bbox_inches=bounds, dpi=fig.dpi)
        output.seek(0)
        return discord.File(output, filename='plot.png')
    except BaseException:
        output.close()
        raise
    finally:
        plt.close(fig)

def plot_rating_bg(ranks):
    ymin, ymax = plt.gca().get_ylim()
    bgcolor = plt.gca().get_facecolor()
    for rank in ranks:
        plt.axhspan(rank.low, rank.high, facecolor=rank.color_graph, alpha=0.8, edgecolor=bgcolor, linewidth=0.5)

    locs, labels = plt.xticks()
    for loc in locs:
        plt.axvline(loc, color=bgcolor, linewidth=0.5)
    plt.ylim(ymin, ymax)
