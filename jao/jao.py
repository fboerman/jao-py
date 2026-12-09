import requests
import pandas as pd
import json
from multiprocessing import Pool
import itertools
from .exceptions import NoMatchingDataError
from .parsers import parse_final_domain, parse_base_output, parse_monitoring
from .util import to_snake_case
from zipfile import ZipFile
from io import BytesIO
import os
from time import sleep


__title__ = "jao-py"
__author__ = "Frank Boerman-Lima"
__version__ = "0.8.9"
__license__ = "MIT"

# since september 2026 some endpoints are forced to have a pagination setup. to prevent making invalid queries this is hardcoded config in this package
PAGINATED_ENDPOINTS = [
    'shadowPrices',
    'validationReductions'
]


TSO_ALIASES = {
    "APG": "10XAT-APG------Z",
    "CEPS": "10XCZ-CEPS-GRIDE",
    "ELES": "10XSI-ELES-----1",
    "AMPRION": "10XDE-RWENET---W",
    "50HERTZ": "10XDE-VE-TRANSMK",
    "TRANSELECTRICA": "10XRO-TEL------2",
    "TENNETGMBH": "10XDE-EON-NETZ-C",
    "TRANSNETBW": "10XDE-ENBW--TNGX",
    "TENNETBV": "10X1001A1001A361",
    "SEPS": "10XSK-SEPS-GRIDB",
    "RTE": "10XFR-RTE------Q",
    "PSE": "10XPL-TSO------P",
    "MAVIR": "10X1001A1001A329",
    "HOPS": "10XHR-HEP-OPS--A",
    "ELIA": "10X1001A1001A094",
}

class JaoPublicationToolClientBase:
    def __init__(self, api_key: str = None, proxies: dict = None):
        self.s = requests.Session()
        self.s.headers.update({
            'user-agent': f'jao-py {__version__} (github.com/fboerman/jao-py)'
        })

        if proxies is not None:
            # proxies should be defined as mandated by the requests library: https://requests.readthedocs.io/en/latest/user/advanced/#proxies
            self.s.proxies.update(proxies)

        if api_key is not None:
            self.s.headers.update({
                'Authorization': 'Bearer ' + api_key
            })

        self.NORDIC = 'nordic' in self.BASEURL
        self.version = None # only for intraday

        self.RATE_LIMIT_HANDLER = int(os.getenv("RATE_LIMIT_HANDLER", 60))
        self.JAO_MONITORING_REQUEST_TIMEOUT = int(os.getenv('JAO_MONITORING_REQUEST_TIMEOUT', 15))
        self.JAO_REQUEST_TIMEOUT = int(os.getenv('JAO_REQUEST_TIMEOUT', 5*60))

    def _starmap_pull(self, url, params, keyname=None):
        r = self.s.get(url, params=params)
        r.raise_for_status()
        if keyname is not None:
            return r.json()[keyname]
        return r.json()

    def _query_domain(
        self,
        url: str,
        mtu: pd.Timestamp,
        presolved: bool | None = None,
        cne: str | None = None,
        co: str | None = None,
        tso: str | list[str] | None = None,
        urls_only: bool = False,
    ):
        # Guard clause for MTU
        if not isinstance(mtu, pd.Timestamp) or mtu.tzinfo is None:
            raise Exception("Please use a timezoned pandas Timestamp object for mtu")

        # Convert single TSO to list
        tso = [tso] if isinstance(tso, str) else tso

        # Convert MTU to UTC
        mtu = mtu.tz_convert("UTC")

        # Build filter and dump to json
        filter = {}
        if cne is not None:
            filter['CnecName'] = cne
        if co is not None:
            filter['Contingency'] = co
        if presolved is not None:
            filter['NonRedundant' if self.NORDIC else 'Presolved'] = presolved
        if tso is not None:
            filter["Tso"] = [
                TSO_ALIASES.get(t, t) for t in tso
            ]  # Replace aliases if available
        if len(filter) != 0:
            filter_json = json.dumps(filter)
        else:
            filter_json = json.dumps({}) if self.NORDIC else None # for nordic api always send filter

        # if os.getenv('JAO_EXPERIMENTAL_NO_PAGINATION', '0') == '1' and url != 'fbDomainShadowPrice':
        #     params = {
        #         "FromUtc": mtu.isoformat(),
        #         "ToUtc": (mtu + pd.Timedelta(hours=1)).isoformat()
        #     }
        #     if filter_json or self.NORDIC: # for nordic api always send filter
        #         params['Filter'] = filter_json
        #
        #     r = self.s.get(self.BASEURL + url, params=params)
        #     r.raise_for_status()
        #     if r.json()['totalRowsWithFilter'] == 0:
        #         raise NoMatchingDataError
        #     return r.json()['data']

        # first do a call with zero retrieved data to know how much data is available, then pull all at once
        params = {
                "FromUtc": mtu.isoformat(),
                "ToUtc": (mtu + pd.Timedelta(hours=1)).isoformat(),
                "Skip": 0,
                "Take": 1,
            }
        if filter_json:
            params['Filter'] = filter_json

        r = self.s.get(
            self.BASEURL + url,
            params=params,
        )
        r.raise_for_status()

        if r.json()['totalRowsWithFilter'] == 0:
            raise NoMatchingDataError

        # now do new call with all data requested
        # jao servers are not great returning it all at once, but they let you choose your own pagination
        # lets go for chunks of 5000, arbitrarily chosen

        total_num_data = r.json()['totalRowsWithFilter']
        args = []
        for i in range(0, total_num_data, 5000):
            params = {
                "FromUtc": mtu.isoformat(),
                "ToUtc": (mtu + pd.Timedelta(hours=1)).isoformat(),
                "Skip": i,
                "Take": 5000,
            }
            if filter_json:
                params['Filter'] = filter_json
            args.append(
                (
                    self.BASEURL + url,
                    params,
                    "data",
                )
            )

        if urls_only:
            return args

        with Pool() as pool:
            results = pool.starmap(self._starmap_pull, args)

        return list(itertools.chain(*results))

    def _query_call(self, url: str, type: str, d_from: pd.Timestamp, d_to: pd.Timestamp):
        def get(final_url, params):
            r = self.s.get(final_url, params=params, timeout=self.JAO_MONITORING_REQUEST_TIMEOUT if type == 'monitoring' else self.JAO_REQUEST_TIMEOUT)

            if r.status_code == 429 and self.RATE_LIMIT_HANDLER > 0:
                # running into rate limit, then just wait a minute. This is a VERY naive way of handling things but it works
                # if you dont want this set DISABLE_RATE_LIMIT_HANDLER=1 and handle 429 yourself
                sleep(self.RATE_LIMIT_HANDLER)
                r = self.s.get(final_url, params=params)
            if r.status_code == 400:
                if r.json().get("title", '') == 'Invalid date range':
                    # at dst it is possible to get 400 error because jao thinks its more days then 2
                    # simply try both of days separate
                    res = None
                    for d in pd.date_range(d_from, d_to):
                        params2 = params.copy()
                        params2['FromUTC'] = d.tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S.000Z')
                        params2['ToUTC'] = d.replace(hour=23, minute=59).tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S.000Z')
                        r = self.s.get(final_url, params=params2)
                        r.raise_for_status()
                        if res is None:
                            res = r.json()
                        else:
                            res['data'] += r.json()['data']
                    return res
                r.raise_for_status()

            r.raise_for_status()
            return r.json()

        params = {
            'FromUTC': d_from.tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S.000Z'),
            'ToUTC': d_to.tz_convert('UTC').strftime('%Y-%m-%dT%H:%M:%S.000Z')
        }

        if type in PAGINATED_ENDPOINTS:
            data = []
            d = get(url + type, params | {
                'Skip': 0,
                'Take': 1
            })
            total_num_data = d['totalRowsWithFilter']
            for i in range(0, total_num_data, 5000):
                data += get(url + type, params | {
                    'Skip': i,
                    'Take': 5000
                })['data']

            return data

        return get(url + type, params=params)['data']

    def _query_base_fromto(self, d_from: pd.Timestamp, d_to: pd.Timestamp, type: str, split_days=True) -> list[dict]:
        if type in ['monitoring']:
            url = self.BASEURL.replace('/data/', '/system/')
        else:
            url = self.BASEURL
        # align on SDAC/SIDC business days, so in timezone amsterdam
        d_from = d_from.tz_convert('Europe/Amsterdam')
        d_to = d_to.tz_convert('Europe/Amsterdam')
        data_total = []
        for day in pd.date_range(d_from.strftime('%Y-%m-%d'), d_to.strftime('%Y-%m-%d'), tz='Europe/Amsterdam', freq='2D'):
            d_from_part = day
            if d_from_part < d_from:
                d_from_part = d_from
            # Advance calendar days so DST does not skip or overlap dates.
            d_to_part = (day + pd.DateOffset(days=1)).replace(hour=23, minute=59)
            if d_to_part > d_to:
                d_to_part = d_to
            data_total += self._query_call(url, type, d_from_part, d_to_part)

        if len(data_total) == 0:
            raise NoMatchingDataError
        return data_total

    def _query_base_day(self, day: pd.Timestamp, type: str) -> list[dict]:
        d_from = day.replace(hour=0, minute=0)
        d_to = day.replace(hour=23, minute=59)
        return self._query_base_fromto(
            d_from=d_from,
            d_to=d_to,
            type=type,
            split_days=False
        )

class JaoPublicationToolClient(JaoPublicationToolClientBase):
    BASEURL = "https://publicationtool.jao.eu/core/api/data/"

    def query_final_domain(
        self,
        mtu: pd.Timestamp,
        presolved: bool = None,
        cne: str = None,
        co: str = None,
        tso: str | list[str] | None = None,
        urls_only: bool = False,
    ) -> list[dict]:
        return self._query_domain(
            "finalComputation",
            mtu=mtu,
            presolved=presolved,
            cne=cne,
            co=co,
            tso=tso,
            urls_only=urls_only,
        )

    def query_prefinal_domain(
        self,
        mtu: pd.Timestamp,
        presolved: bool = None,
        cne: str = None,
        co: str = None,
        tso: str | list[str] | None = None,
        urls_only: bool = False,
    ) -> list[dict]:
        return self._query_domain(
            "preFinalComputation",
            mtu=mtu,
            presolved=presolved,
            cne=cne,
            co=co,
            tso=tso,
            urls_only=urls_only,
        )

    def query_initial_domain(
        self,
        mtu: pd.Timestamp,
        presolved: bool = None,
        cne: str = None,
        co: str = None,
        tso: str | list[str] | None = None,
        urls_only: bool = False,
    ) -> list[dict]:
        mtu = mtu.tz_convert('UTC')

        return self._query_domain(
            "initialComputation",
            mtu=mtu,
            presolved=presolved,
            cne=cne,
            co=co,
            tso=tso,
            urls_only=urls_only,
        )

    def query_net_position(self, day: pd.Timestamp) -> list[dict]:
        return self._query_base_day(
            day=day,
            type='netPos'
        )

    def query_net_position_fromto(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(d_from, d_to, 'netPos')


    def query_active_constraints(self, day: pd.Timestamp) -> list[dict]:
        # although the same skip/take mechanism is active on this endpoint as the final domain, this is not needed to be used
        #   by definition active constraints are only a few so its overkill to start pagination
        # for the same reason this endpoint returns a whole day at once instead of per hour since there are not many
        #  and you probably want the whole day anyway
        # for the date range to be correct make sure the day input has a timezone!

        return self._query_base_day(
            day=day,
            type='shadowPrices'
        )

    def query_lta(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(d_from, d_to, 'lta')

    def query_validations(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(d_from, d_to, 'validationReductions')

    def query_maxbex(self, day: pd.Timestamp) -> list[dict]:
        return self._query_base_day(day, 'maxExchanges')

    def query_minmax_np(self, day: pd.Timestamp) -> list[dict]:
        return self._query_base_day(day, 'maxNetPos')

    def query_allocationconstraint(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(d_from, d_to, 'allocationConstraint')

    def query_status(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(d_from, d_to, 'spanningDefaultFBP')

    def query_price_spread(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(d_from, d_to, 'priceSpread')

    def query_scheduled_exchange(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(d_from, d_to, 'scheduledExchanges')

    def query_alpha_factor(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(d_from, d_to, 'alphaFactor')

    def query_monitoring(self, day: pd.Timestamp) -> list[dict]:
        return self._query_base_day(day, 'monitoring')

    def query_d2cf(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(
            d_from=d_from, d_to=d_to,
            type='d2CF' if not self.NORDIC else 'cgmForeCast'
        )

    def query_refprog(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(
            d_from=d_from, d_to=d_to,
            type='refprog'
        )

    def query_congestion_income(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(
            d_from=d_from, d_to=d_to,
            type='congestionIncome'
        )

    def query_atc(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        # has different meaning depending on CCR
        # for Core: ATCs on CORE external borders
        # for ITN: IBWT -> ATC's
        return self._query_base_fromto(
            d_from=d_from, d_to=d_to,
            type='atc'
        )

    def query_reference_netposition(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> list[dict]:
        return self._query_base_fromto(
            d_from=d_from, d_to=d_to,
            type='referenceNetPosition'
        )

class JaoPublicationToolPandasClient(JaoPublicationToolClient):
    def _query_mirror(self, name: str, date: str) -> pd.DataFrame:
        r = requests.get(f'https://fb.amunmirror.eu/dacc/{name}/{date}')
        if r.status_code != 200:
            return None

        zf = ZipFile(BytesIO(r.content))
        zf.namelist()
        return pd.read_csv(zf.open(zf.namelist()[0]))

    def query_final_domain(
        self,
        mtu: pd.Timestamp,
        presolved: bool = None,
        cne: str = None,
        co: str = None,
        tso: str | list[str] | None = None
    ) -> pd.DataFrame:

        return parse_final_domain(
            super().query_final_domain(
                mtu=mtu, presolved=presolved, cne=cne, co=co, tso=tso
            )
        )

    def query_final_domain_day(
        self,
        day: pd.Timestamp,
        presolved: bool = None,
        cne: str = None,
        co: str = None,
        tso: str | list[str] | None = None,
        use_mirror: bool = False,
    ) -> pd.DataFrame:
        """
        this function is a simple utility to call query_final_domain in a loop
        the hour of the timestamp is ignored here
        when use_mirror (or JAO_USE_MIRROR=1 in env) is set data is returned from fb.amunmirror.eu
        when using mirror all filters are ignored!
        """
        if (use_mirror or os.getenv('JAO_USE_MIRROR', '0') == '1') and self.version is None and not self.NORDIC:
            df = self._query_mirror(name='final_domain', date=day.tz_convert('Europe/Amsterdam').strftime('%Y-%m-%d'))
            if df is not None:
                return df

        df = []
        for mtu in pd.date_range(day.strftime('%Y-%m-%d'), day.strftime('%Y-%m-%d 23:59'), freq='h', tz='Europe/Amsterdam'):
            df.append(parse_final_domain(
                super().query_final_domain(
                    mtu=mtu, presolved=presolved, cne=cne, co=co, tso=tso
                )
            ))
        return pd.concat(df)

    def query_prefinal_domain(
        self,
        mtu: pd.Timestamp,
        presolved: bool = None,
        cne: str = None,
        co: str = None,
        tso: str | list[str] | None = None
    ) -> pd.DataFrame:

        return parse_final_domain(
            super().query_prefinal_domain(
                mtu=mtu, presolved=presolved, cne=cne, co=co, tso=tso
            )
        )

    def query_prefinal_domain_day(
        self,
        day: pd.Timestamp,
        cne: str = None,
        co: str = None,
        tso: str | list[str] | None = None,
        use_mirror: bool = False,
    ) -> pd.DataFrame:
        """
        this function is a simple utility to call query_final_domain in a loop
        the hour of the timestamp is ignored here
        when use_mirror (or JAO_USE_MIRROR=1 in env) is set data is returned from fb.amunmirror.eu
        when using mirror all filters are ignored!
        """
        if (use_mirror or os.getenv('JAO_USE_MIRROR', '0') == '1') and self.version is None and not self.NORDIC:
            df = self._query_mirror(name='prefinal_domain', date=day.tz_convert('Europe/Amsterdam').strftime('%Y-%m-%d'))
            if df is not None:
                return df

        df = []
        for mtu in pd.date_range(day.strftime('%Y-%m-%d'), day.strftime('%Y-%m-%d 23:59'), freq='h', tz='Europe/Amsterdam'):
            df.append(parse_final_domain(
                super().query_prefinal_domain(
                    mtu=mtu, cne=cne, co=co, tso=tso
                )
            ))
        return pd.concat(df)


    def query_initial_domain(
        self,
        mtu: pd.Timestamp,
        presolved: bool = None,
        cne: str = None,
        tso: str | list[str] | None = None,
        co: str = None,
    ) -> pd.DataFrame:
        return parse_final_domain(
            super().query_initial_domain(
                mtu=mtu, presolved=presolved, cne=cne, co=co, tso=tso
            )
        )

    def query_allocationconstraint(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_allocationconstraint(d_from=d_from, d_to=d_to)
        ).rename(columns=lambda c: c.split('_')[1] + '_' + ('import' if 'Down' in c.split('_')[0] else 'export'))

    def query_net_position(self, day: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_net_position(day=day)
        ).rename(columns=lambda x: x.replace('hub_', '')) \
            .rename(columns={'DE': 'DE_LU'})

    def query_net_position_fromto(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_net_position_fromto(d_from=d_from, d_to=d_to)
        ).rename(columns=lambda x: x.replace('hub_', '')) \
            .rename(columns={'DE': 'DE_LU'})


    def query_active_constraints(self, day: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_active_constraints(day=day)
        ).rename(columns=lambda x: to_snake_case(x) if 'hub' not in x else x) \
            .rename(columns={'id': 'id_original'}) \
            .rename(columns=lambda x: x.replace('hub_', 'ptdf_'))

    def query_maxbex(self, day: pd.Timestamp, from_zone: str = None, to_zone: str = None) -> pd.DataFrame:
        df = parse_base_output(
            super().query_maxbex(day=day)
        ).rename(columns=lambda x: x.lstrip('border_').replace('_', '>', 1))

        if from_zone is not None:
            df = df[[c for c in df.columns if c.split('>')[0] == from_zone]]

        if to_zone is not None:
            df = df[[c for c in df.columns if c.split('>')[1] == to_zone]]

        return df

    def query_minmax_np(self, day: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_minmax_np(day=day)
        )

    def query_lta(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_lta(d_from=d_from, d_to=d_to)
        )

    def query_validations(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        df = parse_base_output(
            super().query_validations(d_from=d_from, d_to=d_to)
        ).rename(columns=lambda c: to_snake_case(c) if not c.startswith('coreNp_') else c)
        # sometimes JAO returns some strange data, probably because its still loading, filter that out here
        df = df[~df['tso'].str.contains('CBCO')]
        if len(df) == 0:
            raise NoMatchingDataError
        return df

    def query_status(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_status(d_from=d_from, d_to=d_to)
        ).drop(columns=['lastModifiedOn'])

    def query_alpha_factor(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_alpha_factor(d_from=d_from, d_to=d_to)
        ).drop(columns=['lastModifiedOn'])

    def query_price_spread(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> (
            pd.DataFrame):
        return parse_base_output(
            super().query_price_spread(d_from=d_from, d_to=d_to)
        )

    def query_scheduled_exchange(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> (
            pd.DataFrame):
        return parse_base_output(
            super().query_scheduled_exchange(d_from=d_from, d_to=d_to)
        )

    def query_monitoring(self, day: pd.Timestamp) -> pd.DataFrame:
        return parse_monitoring(
            super().query_monitoring(day=day)
        )

    def query_d2cf(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_d2cf(d_from=d_from, d_to=d_to)
        )

    def query_refprog(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_refprog(d_from=d_from, d_to=d_to)
        )

    def query_congestion_income(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_congestion_income(d_from=d_from, d_to=d_to)
        )

    def query_atc(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_atc(d_from=d_from, d_to=d_to)
        )

    def query_reference_netposition(self, d_from: pd.Timestamp, d_to: pd.Timestamp) -> pd.DataFrame:
        return parse_base_output(
            super().query_reference_netposition(d_from=d_from, d_to=d_to)
        ).rename(columns=lambda c: c.replace('globalNetPosition_', ''))

