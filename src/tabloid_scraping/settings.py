BOT_NAME = "tabloid_scraping"
SPIDER_MODULES = ["tabloid_scraping.spiders"]
NEWSPIDER_MODULE = "tabloid_scraping.spiders"

ROBOTSTXT_OBEY = True
CONCURRENT_REQUESTS_PER_DOMAIN = 1
DOWNLOAD_DELAY = 1
FEED_EXPORT_ENCODING = "utf-8"
LOG_LEVEL = "INFO"
