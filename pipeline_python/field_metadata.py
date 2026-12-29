"""Units and time meaning for the supported CERRA single-level fields."""

# Native CERRA precipitation and evaporation are mass per area, not metres.
# See ECMWF CERRA product user guide, single-level parameters.
UNITS = {
    'si10': 'm s**-1', 'wdir10': 'Degree true', 't2m': 'K', 'skt': 'K',
    'r2': '%', 'sp': 'Pa', 'ewss': 'N m-2', 'nsss': 'N m-2',
    'tp': 'kg m-2 s-1', 'eva': 'kg m-2 s-1',
    **dict.fromkeys(('ssr','ssrd','str','strd','sshf','slhf'), 'W m-2'),
}
STATE_TIME = {'cell_methods':'time: point', 'time_convention':'instantaneous at timestamp (UTC)'}
FLUX_TIME = {'cell_methods':'time: mean (interval: 1 hour)',
             'time_convention':'average over the hour ending at the timestamp (UTC)'}
LEGACY_FLUX_TIME = 'end of hourly accumulation interval'


def native_unit(field, unit):
    """Reject changes of scale/dimension rather than silently relabeling values."""
    expected = {
        **dict.fromkeys(('ssr','ssrd','str','strd','sshf','slhf'), {'J m-2','J/m^2','J/m2'}),
        **dict.fromkeys(('tp','eva'), {'kg m-2','kg/m^2','kg/m2'}),
        **dict.fromkeys(('ewss','nsss'), {'N m-2 s','N s m-2','Pa s','N s/m^2','N s/m2','N/m^2 s'}),
        'si10': {'m s-1','m/s'}, 'wdir10': {'Degree true'},
        't2m': {'K'}, 'skt': {'K'}, 'sp': {'Pa'}, 'r2': {'%'},
    }
    # Normalize exponent notation only. Do not normalize unit prefixes.
    normalized = str(unit).strip().replace('**','').replace('^-','-')
    if field in expected and normalized not in expected[field]:
        raise ValueError(f'Unexpected native units for {field}: {unit!r}')


def check_time_metadata(field, attrs, is_flux, legacy=False):
    expected = FLUX_TIME if is_flux else STATE_TIME
    if all(attrs.get(key) == value for key,value in expected.items()):
        return
    if legacy:
        # Legacy states did not declare time_convention. An explicit,
        # contradictory time method is never accepted.
        method = attrs.get('cell_methods')
        convention = attrs.get('time_convention')
        if is_flux and convention == LEGACY_FLUX_TIME and method in (None, '', 'time: mean', FLUX_TIME['cell_methods']):
            return
        if not is_flux and convention in (None, '', STATE_TIME['time_convention']) and method in (None, '', STATE_TIME['cell_methods']):
            return
    raise ValueError(f'Ambiguous or incorrect time metadata for {field}: '
                     f'{attrs.get("time_convention")!r}, {attrs.get("cell_methods")!r}')
