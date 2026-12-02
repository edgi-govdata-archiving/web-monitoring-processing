from datetime import UTC, datetime, timedelta, timezone
from dateutil.parser import parse as parse_datetime
import json
import os
from pathlib import Path
from unittest.mock import patch
from vcr import VCR
from vcr.record_mode import RecordMode
from wayback import CdxRecord, WaybackClient
from web_monitoring.cli.cli import (WaybackRecordsWorker, import_ia_urls,
                                    import_ia_db_urls,
                                    _is_valid, validate_db_credentials,
                                    _sample_daily_cdx,
                                    save_unplaybackable_mementos,
                                    timestamp)


# The only matters when re-recording the tests for vcr.
AUTH_ENVIRON = {
    'WEB_MONITORING_DB_URL': 'https://api.monitoring.envirodatagov.org',
    'WEB_MONITORING_DB_EMAIL': 'public.access@envirodatagov.org',
    'WEB_MONITORING_DB_PASSWORD': 'PUBLIC_ACCESS'
}

# This stashes HTTP responses in local files (one per test) so that an actual
# server does not have to be running.
cassette_library_dir = str(Path(__file__).parent / Path('cassettes/cli'))
ia_vcr = VCR(
         serializer='yaml',
         cassette_library_dir=cassette_library_dir,
         record_mode=RecordMode.NONE if os.getenv('CI') else RecordMode.ONCE,
         match_on=['uri', 'method'],
         filter_headers=['authorization'],
)


def test_is_valid():
    valid_url = 'https://example.com'
    valid_url_without_tld = 'https://google'
    invalid_url = 'asldkfje'

    assert _is_valid(valid_url)
    assert _is_valid(valid_url_without_tld)
    assert not _is_valid(invalid_url)


@ia_vcr.use_cassette()
def test_format_memento():
    with WaybackClient() as client:
        url = 'https://www.fws.gov/birds/'
        cdx_records = client.search(url, from_date='20171124151314',
                                    to_date='20171124151316')
        record = next(cdx_records)
        memento = client.get_memento(record.raw_url, exact_redirects=False)
        worker = WaybackRecordsWorker(None, None, None, None, None)
        version = worker.format_memento(memento, record, ['maintainer'],
                                        ['tag'])

        assert isinstance(version, dict)

        assert version['url'] == url
        assert version['page_maintainers'] == ['maintainer']
        assert version['page_tags'] == ['tag']
        assert version['title'] == "U.S. Fish & Wildlife Service - Migratory Bird Program | Conserving America's Birds"

        assert version['capture_time'] == '2017-11-24T15:13:15Z'
        assert version['body_url'] == f'https://web.archive.org/web/20171124151315id_/{url}'
        assert version['body_hash'] == 'ae433414499f91630983fc379d9bafae67250061178930b8779ee76c82485491'
        assert version['source_type'] == 'internet_archive'
        assert version['status'] == 200
        assert version['media_type'] == 'text/html'
        assert version['headers'] == {
            'content-type': 'text/html',
            'date': 'Fri, 24 Nov 2017 15:13:14 GMT',
            'strict-transport-security': 'max-age=31536000; includeSubDomains; preload',
            'transfer-encoding': 'chunked'
        }
        assert version['source_metadata'] == {
            'view_url': 'https://web.archive.org/web/20171124151315/https://www.fws.gov/birds/'
        }


@ia_vcr.use_cassette()
def test_format_memento_handles_redirects():
    with WaybackClient() as client:
        url = 'https://www.epa.gov/ghgreporting/san5779-factsheet'
        final_url = 'https://www.epa.gov/ghgreporting/proposed-rule-fact-sheet-greenhouse-gas-reporting-program-addition-global-warming'

        cdx_records = client.search(url, from_date='20180808094144',
                                    to_date='20180808094145')
        record = next(cdx_records)
        memento = client.get_memento(record.raw_url, exact_redirects=False)
        worker = WaybackRecordsWorker(None, None, None, None, None)
        version = worker.format_memento(memento, record, None, None)

        assert isinstance(version, dict)
        assert version['source_metadata']['redirected_url'] == final_url
        assert len(version['source_metadata']['redirects']) == 2
        assert version['source_metadata']['redirects'][0] == url
        assert version['source_metadata']['redirects'][1] == final_url
        assert len(version['source_metadata']['statuses']) == 2
        assert version['source_metadata']['statuses'][0] == 301
        assert version['source_metadata']['statuses'][1] == 200


@ia_vcr.use_cassette()
def test_format_memento_pdf():
    with WaybackClient() as client:
        url = 'https://www.epa.gov/sites/production/files/2016-08/documents/oar-climate-change-adaptation-plan.pdf'
        cdx_records = client.search(url, from_date='20200430024232',
                                    to_date='20200430024232')
        record = next(cdx_records)
        memento = client.get_memento(record.raw_url, exact_redirects=False)
        worker = WaybackRecordsWorker(None, None, None, None, None)
        version = worker.format_memento(memento, record, ['maintainer'],
                                        ['tag'])

        assert isinstance(version, dict)

        assert version['url'] == url
        assert version['page_maintainers'] == ['maintainer']
        assert version['page_tags'] == ['tag']
        assert version['title'] == "EPA Office of Air and Radiation Climate Change Adaptation Implementation Plan, June 2014"
        assert version['capture_time'] == '2020-04-30T02:42:32Z'
        assert version['body_url'] == f'https://web.archive.org/web/20200430024232id_/{url}'
        assert version['body_hash'] == 'bdfd8c1ee22b70cd1b8bd513989822e066a9656f4578606ef3d5feb6204e3dc6'
        assert version['source_type'] == 'internet_archive'
        assert version['status'] == 200
        assert version['media_type'] == 'application/pdf'
        assert version['headers'] == {
            'accept-ranges': 'bytes',
            'cache-control': 'max-age=572',
            'connection': 'close',
            'content-length': '375909',
            'content-type': 'application/pdf',
            'date': 'Thu, 30 Apr 2020 02:42:32 GMT',
            'etag': '"12c958e520c9ff580f52ee11446c5e0c:1579909999.298098"',
            'expires': 'Thu, 30 Apr 2020 02:52:04 GMT',
            'last-modified': 'Tue, 16 Aug 2016 15:43:21 GMT',
            'server': 'AkamaiNetStorage',
            'server-timing': 'cdn-cache; desc=HIT, edge; dur=141',
            'strict-transport-security': 'max-age=31536000; preload;',
            'x-content-type-options': 'nosniff'
        }
        assert version['source_metadata'] == {
            'view_url': 'https://web.archive.org/web/20200430024232/https://www.epa.gov/sites/production/files/2016-08/documents/oar-climate-change-adaptation-plan.pdf'
        }


@ia_vcr.use_cassette()
def test_html_title_parsing():
    with WaybackClient() as client:
        url = 'https://www.cdc.gov/coronavirus/2019-ncov/travelers/after-travel-precautions-japanese.html'
        cdx_records = client.search(url, from_date='20201123000000',
                                    to_date='20201124000000')
        record = next(cdx_records)
        memento = client.get_memento(record.raw_url, exact_redirects=False)
        worker = WaybackRecordsWorker(None, None, None, None, None)
        version = worker.format_memento(memento, record, [], [])
        assert version['title'] == '旅行後 | CDC'


# TODO: this test covers some of the various error cases, but probably not all
# of them, and has a pretty big cassette file. We should *probably* rewrite it
# with mock db.client and wayback.WaybackClient instances that exercise all the
# various errors (BlockedByRobots, Unplaybackable, RetryError, etc.) that could
# arise from the clients.
# NOTE: generating the cassette also requires special access.
@ia_vcr.use_cassette()
@patch.dict(os.environ, AUTH_ENVIRON)
def test_complete_import_ia_db_urls():
    # The only real goal in this test is to make sure it doesn't raise.
    import_ia_db_urls(from_date=datetime(2019, 1, 1, 3, 0, tzinfo=UTC),
                      to_date=datetime(2019, 1, 2, 3, 0, tzinfo=UTC),
                      sample_rate=4,
                      url_pattern='*epa.gov/hfstudy/epa*')


@ia_vcr.use_cassette()
def test_import_skips_bad_mementos(capsys):
    import_ia_urls(
        urls=['https://highways.dot.gov/safety/data-analysis-tools/rsdp/rsdp-tools/highway-performance-monitoring-system-hpms'],
        from_date=datetime(2026, 4, 16, 0, tzinfo=UTC),
        to_date=datetime(2026, 4, 16, 4, tzinfo=UTC),
        sample_rate=0,
        dry_run=True,
    )

    captured = capsys.readouterr()
    assert '"capture_time": "2026-04-16T01:27:35Z"' in captured.out
    assert '"capture_time": "2026-04-16T01:07:08Z"' not in captured.out
    assert ' 1 success' in captured.err
    assert ' 7 skipped - low quality' in captured.err


@ia_vcr.use_cassette()
@patch.dict(os.environ, AUTH_ENVIRON)
def test_validate_db_credentials():
    validate_db_credentials()


class TestSampleDailyCdx:
    def cdx(
        self,
        original: str = 'https://www.epa.gov',
        timestamp: datetime | str = '',
        mimetype: str = 'text/html',
        statuscode: int | None = 200,
        **kwargs
    ) -> CdxRecord:
        if isinstance(timestamp, str):
            timestamp = parse_datetime(timestamp)
        return CdxRecord(
            urlkey=kwargs.pop('urlkey', original),
            original=original,
            timestamp=timestamp,
            mimetype=mimetype,
            statuscode=statuscode,
            digest='xyz',
            length=10000
        )

    def test_it_uses_the_best_when_1_sample(self):
        records = [
            self.cdx(timestamp='2026-01-01T00:00:00Z', statuscode=None),
            self.cdx(timestamp='2026-01-01T01:00:00Z', statuscode=200),
            self.cdx(timestamp='2026-01-01T02:00:00Z', statuscode=403),
        ]

        assert list(_sample_daily_cdx(1)(records)) == [records[1]]

    def test_it_includes_the_best_when_many_samples(self):
        records = [
            self.cdx(timestamp='2026-01-01T00:00:00Z', statuscode=404),
            self.cdx(timestamp='2026-01-01T01:00:00Z', statuscode=400),
            self.cdx(timestamp='2026-01-01T02:00:00Z', statuscode=500),
            self.cdx(timestamp='2026-01-01T03:00:00Z', statuscode=200),
            self.cdx(timestamp='2026-01-01T04:00:00Z', statuscode=418),
        ]

        assert list(_sample_daily_cdx(2)(records)) == [records[3], records[4]]

    def test_it_samples_exact_if_input_only_has_valid_records(self):
        records = [
            self.cdx(timestamp='2026-01-01T00:00:00Z', statuscode=200),
            self.cdx(timestamp='2026-01-01T01:00:00Z', statuscode=200),
            self.cdx(timestamp='2026-01-01T02:00:00Z', statuscode=404),
            self.cdx(timestamp='2026-01-01T03:00:00Z', statuscode=500),
            self.cdx(timestamp='2026-01-01T04:00:00Z', statuscode=201),
        ]

        assert list(_sample_daily_cdx(2, maximum=4)(records)) == [
            records[0],
            records[4],
        ]

    def test_it_samples_maximum_if_input_has_unknown_records(self):
        records = [
            self.cdx(timestamp='2026-01-01T00:00:00Z', statuscode=200),
            self.cdx(timestamp='2026-01-01T01:00:00Z', statuscode=None),
            self.cdx(timestamp='2026-01-01T02:00:00Z', statuscode=404),
            self.cdx(timestamp='2026-01-01T03:00:00Z', statuscode=403),
            self.cdx(timestamp='2026-01-01T04:00:00Z', statuscode=404),
        ]

        assert list(_sample_daily_cdx(2, maximum=4)(records)) == [
            records[0],
            records[1],
            records[3],
            records[4],
        ]

    def test_it_drops_invalid_if_not_needed(self):
        """
        Given input with enough valid or unknown records to meet sample size
        (not maximum), it should never sample invalid records.
        """
        records = [
            self.cdx(timestamp='2026-01-01T00:00:00Z', statuscode=200),
            self.cdx(timestamp='2026-01-01T01:00:00Z', statuscode=429),
            self.cdx(timestamp='2026-01-01T02:00:00Z', statuscode=403),
            self.cdx(timestamp='2026-01-01T03:00:00Z', statuscode=404),
        ]

        assert list(_sample_daily_cdx(2, maximum=4)(records)) == [
            records[0],
            records[2],
            records[3],
        ]

    def test_it_includes_invalid_if_needed(self):
        """
        Given input without enough valid or unknown records to meet the sample
        size, it should include only enough invalid records to meet the sample
        size (not the maximum size).
        """
        records = [
            self.cdx(timestamp='2026-01-01T00:00:00Z', statuscode=200),
            self.cdx(timestamp='2026-01-01T01:00:00Z', statuscode=429),
            self.cdx(timestamp='2026-01-01T02:00:00Z', statuscode=403),
            self.cdx(timestamp='2026-01-01T03:00:00Z', statuscode=429),
            self.cdx(timestamp='2026-01-01T04:00:00Z', statuscode=401),
        ]

        assert list(_sample_daily_cdx(3, maximum=5)(records)) == [
            records[0],
            records[2],
            records[1],
        ]


class TestTimestamp:
    def test_it_leaves_strings_alone(self):
        assert 'hello' == timestamp('hello')

    def test_it_has_second_precision(self):
        assert '2026-01-01T01:01:01+01:00' == timestamp(datetime(2026, 1, 1, 1, 1, 1, 1, tzinfo=timezone(timedelta(hours=1))))

    def test_it_uses_z_for_utc(self):
        assert '2026-01-01T01:01:01Z' == timestamp(datetime(2026, 1, 1, 1, 1, 1, 1, tzinfo=UTC))

    def test_it_treats_naive_datetimes_as_utc(self):
        assert '2026-01-01T01:01:01Z' == timestamp(datetime(2026, 1, 1, 1, 1, 1, 1))


class TestSaveUnplaybackableMementos:
    def test_it_drops_expired_entries(self, tmp_path: Path):
        path = tmp_path / 'unplaybackable.json'
        unexpired = {
            'a': (datetime.now(UTC) - timedelta(seconds=1)).isoformat(),
            'b': (datetime.now(UTC) - timedelta(seconds=2)).isoformat(),
        }
        input = {
            'c': (datetime.now(UTC) - timedelta(seconds=10)).isoformat(),
            'd': (datetime.now(UTC) - timedelta(seconds=11)).isoformat(),
            **unexpired,
        }
        save_unplaybackable_mementos(path, input, expiration=8)
        assert json.loads(path.read_text()) == unexpired

    def test_it_handles_datetimes(self, tmp_path: Path):
        path = tmp_path / 'unplaybackable.json'
        unexpired = {
            'a': (datetime.now(UTC) - timedelta(seconds=1)).isoformat(),
            'b': datetime.now(UTC) - timedelta(seconds=2),
        }
        input = {
            'c': (datetime.now(UTC) - timedelta(seconds=10)).isoformat(),
            'd': datetime.now(UTC) - timedelta(seconds=11),
            **unexpired,
        }
        save_unplaybackable_mementos(path, input, expiration=8)
        assert json.loads(path.read_text()) == {
            k: timestamp(v)
            for k, v in unexpired.items()
        }

    def test_it_treats_naive_datetimes_as_utc(self, tmp_path: Path):
        path = tmp_path / 'unplaybackable.json'
        unexpired = {
            'a': datetime.now(UTC) - timedelta(seconds=2),
        }
        input = {
            'a': unexpired['a'].replace(tzinfo=None),
            'b': datetime.now() - timedelta(hours=24),
        }
        save_unplaybackable_mementos(path, input, expiration=8)
        assert json.loads(path.read_text()) == {
            k: timestamp(v)
            for k, v in unexpired.items()
        }
