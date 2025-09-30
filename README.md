```markdown
# Cost Harvest Code

This notebook outlines a process for harvesting cost-related data, specifically talent salary information, from various online sources. It utilizes asynchronous programming for efficient web scraping and pandas for data manipulation.

## Setup and Imports

This section imports necessary libraries and sets up the environment for asynchronous operations and data processing.

```python
import requests
import asyncio
import aiohttp
import nest_asyncio
import pandas as pd
from bs4 import BeautifulSoup

from tqdm import tqdm
import re
import regex
import urllib

from datetime import datetime, timedelta

def date_time(): return (datetime.utcnow() + timedelta(hours=5, minutes=30)).strftime('%Y-%m-%d_%H-%M-%S')


nest_asyncio.apply()
tqdm.pandas()
```

The `date_time()` function is defined to get the current date and time in a specific format, which is useful for logging and file naming.

```python
date_time()
```

This cell simply calls the `date_time()` function to display the current timestamp.

```python
from google.colab import drive
drive.mount('/content/drive')
```

This cell mounts Google Drive, allowing access to files stored there, which is likely used for input data and saving output.

```python
!pip install fake-useragent
```

This command installs the `fake-useragent` library, which is used to generate realistic User-Agent strings for web requests.

```python
from fake_useragent import UserAgent
```

This line imports the `UserAgent` class from the `fake-useragent` library.

## Country Code Mapping

A dictionary `country_codes_dict` is defined to map country names to their corresponding ISO country codes. This is crucial for constructing URLs for different countries on some websites.

```python
country_codes_dict = { "Brazil": "BR", "China": "CN", "United Kingdom": "GB", "Poland": "PL", "Australia": "AU", "France": "FR", "Colombia": "CO", "Canada": "CA", "Germany": "DE", "Switzerland": "CH", "Sweden": "SE", "Netherlands": "NL", "Hungary": "HU", "Romania": "RO", "United States": "US", "Spain": "ES", "Belgium": "BE", "Italy": "IT", "India": "IN", "Paraguay": "PY", "Bangladesh": "BD", "Argentina": "AR", "Indonesia": "ID", "Türkiye": "TR", "Mexico": "MX", "Portugal": "PT", "Puerto Rico": "PR", "Slovenia": "SI", "Ecuador": "EC", "Denmark": "DK", "Czechia": "CZ", "Pakistan": "PK", "Algeria": "DZ", "Bulgaria": "BG", "Vietnam": "VN", "Japan": "JP", "New Zealand": "NZ", "Nepal": "NP", "Lithuania": "LT", "Egypt": "EG", "Austria": "AT", "Finland": "FI", "Greece": "GR", "Morocco": "MA", "Iran": "IR", "Thailand": "TH", "Peru": "PE", "Angola": "AO", "South Africa": "ZA", "Russia": "RU", "Nigeria": "NG", "Norway": "NO", "Ghana": "GH", "Chad": "TD", "Rwanda": "RW", "Guatemala": "GT", "Mali": "ML", "Singapore": "SG", "Benin": "BJ", "Dominican Republic": "DO", "South Korea": "KR", "Albania": "AL", "Croatia": "HR", "Tunisia": "TN", "Slovakia": "SK", "Jordan": "JO", "Sri Lanka": "LK", "Belarus": "BY", "Venezuela": "VE", "North Macedonia": "MK", "Guinea": "GN", "Botswana": "BW", "Ireland": "IE", "Syria": "SY", "Saudi Arabia": "SA", "Uganda": "UG", "Marshall Islands": "MH", "Chile": "CL", "Cambodia": "KH", "Democratic Republic of the Congo": "CD", "Faroe Islands": "FO", "Sierra Leone": "SL", "Iraq": "IQ", "Bosnia and Herzegovina": "BA", "Zimbabwe": "ZW", "Tanzania": "TZ", "Cayman Islands": "KY", "Cameroon": "CM", "Isle of Man": "IM", "Zambia": "ZM", "Suriname": "SR", "Åland Islands": "AX", "Nicaragua": "NI", "Gibraltar": "GI", "Madagascar": "MG", "Philippines": "PH", "Jersey": "JE", "Fiji": "FJ", "Turkmenistan": "TM", "Lesotho": "LS", "Iceland": "IS", "Laos": "LA", "Kazakhstan": "KZ", "Mozambique": "MZ", "Martinique": "MQ", "Gabon": "GA", "Costa Rica": "CR", "Honduras": "HN", "Oman": "OM", "Latvia": "LV", "Republic of the Congo": "CG", "Armenia": "AM", "Macao": "MO", "Guam": "GU", "Dominica": "DM", "Guyana": "GY", "Seychelles": "SC", "Andorra": "AD", "Serbia": "RS", "Estonia": "EE", "South Sudan": "SS", "El Salvador": "SV", "Maldives": "MV", "Kenya": "KE", "Afghanistan": "AF", "Mauritania": "MR", "Burundi": "BI", "Cyprus": "CY", "Uruguay": "UY", "Panama": "PA", "Yemen": "YE", "Burkina Faso": "BF", "Papua New Guinea": "PG", "Tajikistan": "TJ", "Moldova": "MD", "Trinidad and Tobago": "TT", "Kyrgyzstan": "KG", "Taiwan": "TW", "Ethiopia": "ET", "Comoros": "KM", "Malta": "MT", "Bhutan": "BT", "Mauritius": "MU", "Malaysia": "MY", "French Guiana": "GF", "Eswatini": "SZ", "Senegal": "SN", "Lebanon": "LB", "The Gambia": "GM", "Somalia": "SO", "Georgia": "GE", "Azerbaijan": "AZ", "Uzbekistan": "UZ", "Northern Mariana Islands": "MP", "United Arab Emirates": "AE", "Equatorial Guinea": "GQ", "New Caledonia": "NC", "Bolivia": "BO", "Mongolia": "MN", "Luxembourg": "LU", "Malawi": "MW", "Myanmar (Burma)": "MM", "Niger": "NE", "Israel": "IL", "U.S. Virgin Islands": "VI", "Ukraine": "UA", "Réunion": "RE", "Kuwait": "KW", "Jamaica": "JM", "Sudan": "SD", "Namibia": "NA", "American Samoa": "AS", "Libya": "LY", "Cabo Verde": "CV", "Bahrain": "BH", "Greenland": "GL", "Guernsey": "GG", "Guadeloupe": "GP", "San Marino": "SM", "Saint Lucia": "LC", "Liberia": "LR", "Montenegro": "ME", "Brunei": "BN", "Curaçao": "CW", "The Bahamas": "BS", "Palau": "PW", "Cuba": "CU", "Micronesia": "FM", "Haiti": "HT", "Turks and Caicos Islands": "TC", "Liechtenstein": "LI", "Aruba": "AW", "Barbados": "BB", "Togo": "TG", "Qatar": "QA", "Hong Kong": "HK", "Bermuda": "BM", "Monaco": "MC", "British Virgin Islands": "VG", "Saint Vincent and the Grenadines": "VC" }

async def country_codes_fun(country):
    country = country.strip().title()  # Normalize country name input
    if country in country_codes_dict:
        return country_codes_dict[country]
    else:
        return 'None'

```

```python
await country_codes_fun('United kingdom')
```

This cell tests the `country_codes_fun` with a sample input to verify its functionality.

```python
avoid_duplicata_url = []
```

This list is used to keep track of URLs that have already been processed to avoid redundant requests.

### Talent.com Scraping

This section defines a function to scrape salary data from Talent.com.

#### Talent

```python
await country_codes_fun('india')
```

Another test for the `country_codes_fun` with a different input.

```python
async def talent_page_harvest(session,input,id):
    if '//' not in input:
      role, city , country = input
      locaio_dec = city.lower().replace(' ', '+').replace(',','').strip()
      role_dec = role.lower().replace(' ', '+').replace(',','').strip()
      country_codes = await country_codes_fun(country)
      if 'US'==country_codes:
        country_codes = 'www'
        url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}&location={locaio_dec}"

      url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}"
    else:
      url = input

    if url not in avoid_duplicata_url:
        # avoid_duplicata_url.append(url) # Appending here would prevent fetching from different country codes with same job
        main_headers = {"authority": "www.talent.com",
                        "method": "GET",
                        "User-Agent":'Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.0.0 Safari/537.36'}
        source = 'talent'
        try:
            async with session.get(url,headers = main_headers) as response:
              # res = requests.get(url,headers = main_headers)
              soup = BeautifulSoup(await response.text(),'lxml')
              res_url = response.url
              # return soup
              # Data collect From the Site
              title_ob = soup.find('h1','c-section__header-title').text.strip(' \n')
              title = re.split(': Average| Average',title_ob,flags=re.IGNORECASE)[0].strip()

              try:locations = re.split('salary in the|salary in|salary',str(title_ob.lower().split('average')[1]))[1].strip().split(',')[0]
              except:locations = None

              salary_details = re.findall('(.?)(\d+)(\w+)',re.sub(r'[ \/\n,]', '', soup.find('div',class_="l-card__mainNumber").text))[0]

              avg_salary = salary_details[1]
              symbol = salary_details[0]
              month_year = salary_details[-1]



              try:
                  low_salary = soup.find('div',class_="l-card__stats--lowLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
                  low_salary = re.sub(r'[^\d.]', '', low_salary)
              except:low_salary = None
              try:
                  high_salary = soup.find('div',class_="l-card__stats--highLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
                  high_salary = re.sub(r'[^\d.]', '', high_salary)
              except:high_salary = None
              try:salay_count = re.findall('\d+',soup.find('div',class_="c-card__stats-based").text)[0]
              except:salay_count = None

              dict_result = {'title':title,'location':locations,'symbol':symbol,'avg_salary':avg_salary,'month_year':month_year,'low_salary':low_salary,'high_salary':high_salary,'id':id,'salary_count':salay_count,'source':source,'res_url':res_url}
              return dict_result
        except:
          return {'title':None,'location':None,'symbol':None,'avg_salary':None,'month_year':None,'low_salary':None,'high_salary':None,'id':id,'salary_count':None,'source':source,'res_url':None}

session = aiohttp.ClientSession()
result = await talent_page_harvest(session,'https://za.talent.com/salary?job=software+development+engineer',0)
```

```python
result
```

This cell executes the `talent_page_harvest` function with a sample URL and prints the result.

### Salary Explorer Scraping

This section defines a function to scrape salary data from Salary Explorer.

#### Salary Explorer

```python
async def salary_explorer(session,url,id):
    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'salary explorer'
        async with session.get(url, headers=header) as response:
            status = response.status
            try:
                res_url = response.url
                html = await response.text()
                soup = BeautifulSoup(html, 'lxml')
                heading = soup.find('h1').text
                job, country_year = re.split('Average Salary in|Average Salaries in',heading.strip())
                country_year_parts = country_year.strip().split()
                year = country_year_parts.pop()
                country = ' '.join(country_year_parts)

                sal_block = soup.find('div', class_="salaryblock floatedsalary shadow-light")
                sal_term = sal_block.find('div', style="font-size:.8rem;margin-bottom:2px").b.text
                sal_term = sal_term.split()[1]
                if sal_term.endswith('ly'):
                    sal_term = sal_term[:-2]
                mth_salary = sal_block.find('div', style="font-size:2.2rem").span.text
                sal_code = sal_block.find('div', style="font-size:2.2rem").find('span', style="color:#1da1f2").text
                low_sal = sal_block.find('span', class_="lowest").b.text
                high_sal = sal_block.find('span', class_="highest").b.text

                return {'title':job,'location':country,'year':year,'month_year':sal_term,'crc_code':sal_code,'avg_salary':mth_salary,'low_salary':low_sal,'high_salary':high_sal,'id':id,'source':source,'res_url':res_url}
            except:
                return {'title':None,'location':None,'year':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

result = await salary_explorer(session,'https://www.salaryexplorer.com/average-salary-wage-comparison-sydney-software-engineer-t87j836',0)
```

```python
result
```

This cell executes the `salary_explorer` function with a sample URL and prints the result.

### Salary Expert Scraping

This section defines a function to scrape salary data from Salary Expert. It also installs the `cloudscraper` library, which is useful for handling websites with anti-bot measures.

#### Salary Expert

```python
!pip install cloudscraper -q
```

```python
import cloudscraper
```

```python
avoid_duplicata_url = []
scraper = cloudscraper.create_scraper()
async def salary_expert(session,input,country, id):
        if 'http' in input:
            url = input
            city = country
        else:
            role, city, country = input
            role = role.strip().replace(' ', '-').lower()
            city_str = city.strip().replace(' ', '-').lower().replace(',','')
            url = f'https://www.salaryexpert.com/salary/job/{role}/{city_str}'

        if url not in avoid_duplicata_url:
            avoid_duplicata_url.append(url)
            usr_agnt = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
            source = 'salary expert'
            response = scraper.get(url)

            res_url = response.url
            status = response.status_code

            try:
                soup = BeautifulSoup(response.text, 'lxml')
                link_column = soup.find('div', class_="breadcrumbs")
                key_find = link_column.find_all('li')

                data = [i.a['href'] if i.a else i.text.strip() for i in key_find if i.text.strip().lower() in city.lower() or city.lower() in i.text.strip().lower()]
                if 'http' in data[0]:
                    url = data[0]
                    response = scraper.get(url)
                    soup = BeautifulSoup(response.text, 'lxml')
                else:
                    soup = soup

                loc_city = link_column.find_all('li')[-1].text.strip()
                section = soup.find('div', class_="card overview-card")
                date_updated = link_column.find('span', string=lambda t: t and "Last Updated" in t).text
                date_updated = date_updated.split(':')[1].strip()
                title = section.find('div', class_="card-header").h1.text
                divider = section.find('div', class_="base").h2.text
                base_salary = divider.strip().replace(',','')

                currency_code = re.search(r'\(\w+\)', base_salary).group().strip('()')
                sal_symbol = re.match(r'^\D', base_salary).group()
                avg_sal_amt = re.sub(r'[^\d.]', '', base_salary)
                time_period = re.search(r'/(\w+)', base_salary).group(1)

                hour_card = section.find('div', class_="hourly").h3#.text.strip()
                hr_salary = hour_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                hr_salary = re.sub(r'[^\d.]', '', hr_salary)
                hr_time = hour_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                bonus_card = section.find('div', class_="bonus").h3
                bonus_salary = bonus_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                bonus_salary = re.sub(r'[^\d.]', '', bonus_salary)
                bonus_time = bonus_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                range_sal = section.find('div', class_="chart-container")["data-avgjson"].strip('[]')
                range_sal = eval(range_sal)
                entry_sal = range_sal['Entry']
                senior_sal = range_sal['Senior']

                return {'title':title,'location':loc_city,'update':date_updated,'month_year':time_period,'crc_code':currency_code,'avg_salary':avg_sal_amt,'low_salary':entry_sal,'high_salary':senior_sal,'id':id,'source':source,'res_url':res_url}
            except:
                return {'title':None,'location':None,'update':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

result = await salary_expert(session,'https://www.salaryexpert.com/salary/job/software-developer/india','india',0)
```

```python
result
```

This cell executes the `salary_expert` function with a sample URL and prints the result.

### Salary.com Scraping

This section defines a function to scrape salary data from Salary.com.

#### Salary.com

```python
async def salary_com(session,url,id):

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        sal_dict = dict()
        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'salary.com'
        id = id
        try:
            async with session.get(url, headers=header) as response:
                status = response.status
                res_url = response.url
                if status == 200:
                  soup = BeautifulSoup(await response.text(), 'lxml')
                  title = soup.find('h1').text.split('Salary in')[0].strip()
                  location = soup.h1.find('span', id="header_location").text.strip()
                  avg_sal = soup.find('div', class_="sa-salaryrange-bar-value").text.strip().replace(',','')
                  salary_detail = soup.find('div', class_="padding-left15 padding-right5").text.replace('\n','').replace(',','')

                  try: crc_code = re.findall(r'\Salary(\w+)?(.?)(\d+)', salary_detail)[0][0]
                  except: crc_code = None
                  try: symbol = re.findall(r'\Salary(\w+)?(.?)(\d+)', salary_detail)[0][1]
                  except: symbol = None

                  avg_salary = re.findall(r'(\d+)', avg_sal)[0]
                  low_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-min").text.strip())
                  high_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-max").text.strip())

                  month_year = 'year'

                  return {'title':title,'location':location,'crc_code':crc_code,'symbol':symbol,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url,'month_year':month_year}
                else:
                  return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':res_url,'month_year':None}
        except:
            return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None,'month_year':None}


result = await salary_com(session,'https://www.salary.com/research/in-salary/benchmark/software-engineer-i-salary/in',0)
```

```python
result
```

This cell executes the `salary_com` function with a sample URL and prints the result.

### Economic Research Institute Scraping

This section defines a function to scrape salary data from the Economic Research Institute (ERI).

#### Economic Research Institute

```python
async def erieri(session,input, country,id):
        sal_dict = dict()
        city_map_check = False
        if '//' in input:
            url = input
            city = country
        else:
            city_map_check = True
            role, city = input
            role = role.replace(' ', '-').lower()
            if city == country:
                city_str = ''
            else:
                city_str = city.replace(' ', '-').lower().split(',')[0].strip()
            country = country.strip().replace(' ', '-').lower()

            url = f'https://www.erieri.com/salary/job/{role}/{country}/{city_str}'

        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'erieri'

        if url not in avoid_duplicata_url:
            avoid_duplicata_url.append(url)
            async with session.get(url, headers=header) as response:
                status = response.status
                res_url = response.url
                sal_dict['id'] = id
                sal_dict['status'] = status
                try:
                    soup = BeautifulSoup(await response.text(), 'lxml')
                    if city_map_check:
                        section = soup.find('div', class_="row non-mobile")
                        path_section = section.find('div', class_="col-md-12")
                        key_find = section.find_all('li')
                        data = [i.a['href'] if i.a else i.text.strip(' \n>') for i in key_find if i.text.strip(' \n>').lower() in city.lower() or city.lower() in i.text.strip(' \n>').lower()]
                        if data:
                            if 'http' in data[0]:
                                url = data[0]
                                async with session.get(url, headers=header) as response:
                                    soup = BeautifulSoup(await response.text(), 'lxml')

                            else:
                                soup = soup
                        else:
                            soup = soup
                    section = soup.find('div', class_="row non-mobile")
                    h1_tag = soup.find('h1')
                    title = h1_tag.find('span', class_="job-title").get_text(strip=True)
                    if title.endswith('Salary'):
                        title = title.replace('Salary', '').strip()
                    [h.extract() for h in h1_tag.find_all('span')]
                    locate = h1_tag.get_text(strip=True).lstrip('in ')
                    # locate = soup.h1.find('div', class_="job-location").text.strip()
                    sal_panel = soup.find('div', class_="average-pay-panel")
                    sal_part = sal_panel.find('div', class_="aln-ctr annual-salary-label")
                    avg_sal_part = sal_part.h2.text.strip()
                    crc_code = ''.join(re.findall(r'[A-Z]+', avg_sal_part))
                    symbol = ''.join(regex.findall(r'\p{Sc}', avg_sal_part))

                    salary_details_desc = soup.find('div', class_="aln-lt").text.replace('\n', '').replace(',', '').strip()

                    month_year = re.findall(f'\w+\d+ a (\w+)',salary_details_desc,re.IGNORECASE)[0]

                    avg_salary = re.sub(r'[^\d.]', '', avg_sal_part)
                    update = section.find('div', class_="col-md-4").text.split(':')[1].strip()
                    sal_recap = soup.find('div', id="salaryRecapPanel").p.text
                    content = re.findall(r'is between\s*(.*?)\s*\.', sal_recap, re.DOTALL)
                    cleaned_text_list = [re.sub(r'[^\w.]', '', text) for text in content]
                    low_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[0])
                    high_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[1])
                    return {'title':title,'location':locate,'crc_code':crc_code,'symbol':symbol,'month_year':month_year,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'update':update,'source':source,'res_url':res_url}
                except:
                    return {'title':None,'location':None,'crc_code':None,'symbol':None,'month_year':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'update':None,'source':source,'res_url':None}


session = aiohttp.ClientSession()
result = await erieri(session,'https://www.erieri.com/salary/job/it-software-engineer/malaysia','Australia',1)
```

```python
result
```

This cell executes the `erieri` function with a sample URL and prints the result.

### WorldSalaries.com Scraping

This section defines a function to scrape salary data from WorldSalaries.com.

#### WorldSalaries.com

```python
avoid_duplicata_url = []

async def world_salaries(session,input,id):
    if 'http' in input:
        url = input
    else:
      role, city , country = input
      role = role.strip().replace(' ', '-').lower()
      country = country.replace(' ', '-').lower()
      url = f'https://worldsalaries.com/average-{role}-salary-in-{country}/'
    source = 'worldsalaries'
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        async with session.get(url, headers=header) as response:
            print(response.url)
            status = response.status
            res_url = response.url
            sal_dict = dict()
            sal_dict['id'] = id
            sal_dict['status']= status
            if status == 200:
                soup = BeautifulSoup(await response.text(), 'lxml')
                section = soup.find('div', class_="salary-summary box px-5").find_all('div', class_="columns mb-0")
                h1_find = soup.find('h1').text.strip()
                title = h1_find.split('Salary in')[0].strip()
                year = re.search(r'\b\d{4}\b', h1_find).group()
                avg_salary = section[0].find_all('span')[1].text.strip().replace(',','').split()[0]
                low_salary = section[1].find_all('span')[1].text.strip().replace(',','').split()[0]
                high_salary = section[2].find_all('span')[1].text.strip().replace(',','').split()[0]
                crc_code = section[2].find_all('span')[1].text.strip().replace(',','').split()[1]

                month_year = 'year'

                return {'title':title,'year':year,'crc_code':crc_code,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url,'month_year':month_year}
            else:
                return {'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None,'month_year':None}

session = aiohttp.ClientSession()
result1 = await world_salaries(session,'https://worldsalaries.com/average-data-analyst-salary-in-india/',0)
```

```python
result1
```

This cell executes the `world_salaries` function with a sample URL and prints the result.

### Bing Search

This section focuses on using Bing search to find relevant salary information when direct scraping fails or as a complementary method.

```python
headers = {
    'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
    'accept-language': 'en-US,en;q=0.9,en-IN;q=0.8,ta;q=0.7',
    'avail-dictionary': 'pMvQ2kEO',
    'cache-control': 'max-age=0',
    'ect': '4g',
    'priority': 'u=0, i',
    'sec-ch-ua': '"Not A(Brand";v="8", "Chromium";v="132", "Microsoft Edge";v="132"',
    'sec-ch-ua-arch': '"x86"',
    'sec-ch-ua-bitness': '"64"',
    'sec-ch-ua-full-version': '"132.0.2957.127"',
    'sec-ch-ua-full-version-list': '"Not A(Brand";v="8.0.0.0", "Chromium";v="132.0.6834.111", "Microsoft Edge";v="132.0.2957.127"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-model': '""',
    'sec-ch-ua-platform': '"Windows"',
    'sec-ch-ua-platform-version': '"19.0.0"',
    'sec-fetch-dest': 'document',
    'sec-fetch-mode': 'navigate',
    'sec-fetch-site': 'none',
    'sec-fetch-user': '?1',
    'sec-ms-gec': 'AC81AF6AD88501C2F6376F4159083E316022C9C9C7EC1E66079AEC051A5E002B',
    'sec-ms-gec-version': '2-243.1.3068.127',
    'upgrade-insecure-requests': '1',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36 Edg/132.0.0.0',
    'x-client-data': 'eyIxIjoiMCIsIjIiOiIwIiwiMyI6IjAiLCI0IjoiNjYxNzM1ODE5MTk0MTE3NDc4OSIsIjYiOiJzdGFibGUiLCI5IjoiZGVza3RvcCJ9',
    'x-edge-shopping-flag': '1',
}
```

These headers are configured for making requests to Bing Search, mimicking a browser's behavior.

```python
# from types import NoneType
# headers = {'user-agent':'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36'}

async def operation_harvest_code(soup, id):
    try:
        datas = []
        source = None
        for i in soup.find("ol", id="b_results").find_all("li"):
            try:
                title = i.find("h2").find("a").text
                titel_url = i.find("a", class_="tilk").get("href")
            except:
                title = titel_url = None
            try:
                source = i.find("div", class_="tptt").text
            except:
                source = None
            try:
                desc = i.find("div", class_="b_caption").text.strip()
            except:
                desc = None

            if title != None:
                datas.append((title, titel_url, desc, source, id))

    except:
        datas = [(None, None, None, None, id)]
    return datas


collect_bing_search_url = []
async def bing_search_func(id , role, location, country ,source , conditions, bar):
    cookies = {
    'MUID': '0201097BA8A66650089F1CD0A9C46707',
    '_EDGE_V': '1',
    'MUIDB': '0201097BA8A66650089F1CD0A9C46707',
    'SRCHD': 'AF=NOFORM',
    'SRCHUID': 'V=2&GUID=1358924E1E72451AAA55E46E5B0BF361&dmnchg=1',
    'ak_bmsc': 'D053329C00CA4B7CCE8A73B3467FA163~000000000000000000000000000000~YAAQtozQFxQdh2SVAQAAuDNtfhscb2nQ+adFKumEfdH54SWcaowCBDuMWSL5x+vAeHefB6eST50TEPtw6SgUY8PsxKnq0QXoRwtwQ5LEqqhrPKz02HKUTwjYbxV6S+pC+zNi/qd02MOjLm4d9vdg/PRh891A8MXCaEaexDftUC5eBW5M0UlrSWiqAIZuQ33p/EVheD9MN5u4itHg4JYnLTkCocQjKSztMmz1f48NfgX+tSv+4YIHhqyx7gnXMqgACr0/KhvRVy+RtGvX9BWo/QA/G2E38tWr2SLBw88vHJgRBRDf0jifdgjeHDq98ggu9KZWUutEiIkxAEH3Nwy1aLrigao/Bj/cOcheEZ/Al0MNWnsDKu3VU1OrR5eVxjpdEoEEt5FVTK4=',
    'BCP': 'AD=0&AL=0&SM=0',
    '_UR': 'QS=0&TQS=0&Pn=0',
    '_HPVN': 'CS=eyJQbiI6eyJDbiI6MSwiU3QiOjAsIlFzIjowLCJQcm9kIjoiUCJ9LCJTYyI6eyJDbiI6MSwiU3QiOjAsIlFzIjowLCJQcm9kIjoiSCJ9LCJReiI6eyJDbiI6MSwiU3QiOjAsIlFzIjowLCJQcm9kIjoiVCJ9LCJBcCI6dHJ1ZSwiTXV0ZSI6dHJ1ZSwiTGFkIjoiMjAyNS0wMy0xMFQwMDowMDowMFoiLCJJb3RkIjowLCJHd2IiOjAsIlRucyI6MCwiRGZ0IjpudWxsLCJNdnMiOjAsIkZsdCI6MCwiSW1wIjoyLCJUb2JuIjowfQ==',
    'SRCHUSR': 'DOB=20250310&T=1741582840000',
    '_C_ETH': '1',
    '_EDGE_S': 'F=1&SID=13041DB9118960371652081210EB61AA&mkt=en-in',
    '_RwBf': 'r=0&ilt=1&ihpd=1&ispd=0&rc=0&rb=0&gb=0&rg=200&pc=0&mtu=0&rbb=0&g=0&cid=&clo=0&v=1&l=2025-03-09T08:00:00.0000000Z&lft=0001-01-01T00:00:00.0000000&aof=0&ard=0001-01-01T00:00:00.0000000&rwdbt=0&rwflt=0&rwaul2=0&o=2&p=&c=&t=0&s=0001-01-01T00:00:00.0000000+00:00&ts=2025-03-10T05:00:41.9395611+00:00&rwred=0&wls=&wlb=&wle=&ccp=&cpt=&lka=0&lkt=0&aad=0&TH=',
    '_Rwho': 'u=d&ts=2025-03-10',
    '_SS': 'SID=13041DB9118960371652081210EB61AA&R=0&RB=0&GB=0&RG=200&RP=0',
    'ipv6': 'hit=1741586442478&t=4',
    'SRCHHPGUSR': 'SRCHLANG=en&IG=CAA32D1B4DAA432BB07E8B7D2C398B75&DM=0&BRW=NOTP&BRH=S&CW=340&CH=651&SCW=324&SCH=652&DPR=1.5&UTC=330&PV=19.0.0&HV=1741582842&HVE=CfDJ8GtUudZcSi1Enm88WwQKtCfRf0YY7QymC5L21GSpIRi6lAmVDCAkdGfaULOoRAzF9cOqzhhd1M3X_FitUBiBSDMywV9UIRSJDH3NNyOUgD-JuNIFXvxMhLnBrkTHCVjiYQa9Nkk8eAIdPgC6c1t_Ey9TS88ImtHVtOD2PVKrEoJA&WTS=63877179640',
    }

    headers = {
        'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8',
        'accept-language': 'en-US,en;q=0.9',
        'cache-control': 'no-cache',
        'pragma': 'no-cache',
        'priority': 'u=0, i',
        'referer': 'https://www.bing.com/?toWww=1&redig=50765F82029F4A8C96ED43E20E26DF87',
        'sec-ch-ua': '"Chromium";v="134", "Not:A-Brand";v="24", "Brave";v="134"',
        'sec-ch-ua-arch': '"x86"',
        'sec-ch-ua-bitness': '"64"',
        'sec-ch-ua-full-version-list': '"Chromium";v="134.0.0.0", "Not:A-Brand";v="24.0.0.0", "Brave";v="134.0.0.0"',
        'sec-ch-ua-mobile': '?0',
        'sec-ch-ua-model': '""',
        'sec-ch-ua-platform': '"Windows"',
        'sec-ch-ua-platform-version': '"19.0.0"',
        'sec-fetch-dest': 'document',
        'sec-fetch-mode': 'navigate',
        'sec-fetch-site': 'same-origin',
        'sec-fetch-user': '?1',
        'sec-gpc': '1',
        'upgrade-insecure-requests': '1',
        'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/134.0.0.0 Safari/537.36',
        # 'cookie': 'MUID=0201097BA8A66650089F1CD0A9C46707; _EDGE_V=1; MUIDB=0201097BA8A66650089F1CD0A9C46707; SRCHD=AF=NOFORM; SRCHUID=V=2&GUID=1358924E1E72451AAA55E46E5B0BF361&dmnchg=1; ak_bmsc=D053329C00CA4B7CCE8A73B3467FA163~000000000000000000000000000000~YAAQtozQFxQdh2SVAQAAuDNtfhscb2nQ+adFKumEfdH54SWcaowCBDuMWSL5x+vAeHefB6eST50TEPtw6SgUY8PsxKnq0QXoRwtwQ5LEqqhrPKz02HKUTwjYbxV6S+pC+zNi/qd02MOjLm4d9vdg/PRh891A8MXCaEaexDftUC5eBW5M0UlrSWiqAIZuQ33p/EVheD9MN5u4itHg4JYnLTkCocQjKSztMmz1f48NfgX+tSv+4YIHhqyx7gnXMqgACr0/KhvRVy+RtGvX9BWo/QA/G2E38tWr2SLBw88vHJgRBRDf0jifdgjeHDq98ggu9KZWUutEiIkxAEH3Nwy1aLrigao/Bj/cOcheEZ/Al0MNWnsDKu3VU1OrR5eVxjpdEoEEt5FVTK4=; BCP=AD=0&AL=0&SM=0; _UR=QS=0&TQS=0&Pn=0; _HPVN=CS=eyJQbiI6eyJDbiI6MSwiU3QiOjAsIlFzIjowLCJQcm9kIjoiUCJ9LCJTYyI6eyJDbiI6MSwiU3QiOjAsIlFzIjowLCJQcm9kIjoiSCJ9LCJReiI6eyJDbiI6MSwiU3QiOjAsIlFzIjowLCJQcm9kIjoiVCJ9LCJBcCI6dHJ1ZSwiTXV0ZSI6dHJ1ZSwiTGFkIjoiMjAyNS0wMy0xMFQwMDowMDowMFoiLCJJb3RkIjowLCJHd2IiOjAsIlRucyI6MCwiRGZ0IjpudWxsLCJNdnMiOjAsIkZsdCI6MCwiSW1wIjoyLCJUb2JuIjowfQ==; SRCHUSR=DOB=20250310&T=1741582840000; _C_ETH=1; _EDGE_S=F=1&SID=13041DB9118960371652081210EB61AA&mkt=en-in; _RwBf=r=0&ilt=1&ihpd=1&ispd=0&rc=0&rb=0&gb=0&rg=200&pc=0&mtu=0&rbb=0&g=0&cid=&clo=0&v=1&l=2025-03-09T08:00:00.0000000Z&lft=0001-01-01T00:00:00.0000000&aof=0&ard=0001-01-01T00:00:00.0000000&rwdbt=0&rwflt=0&rwaul2=0&o=2&p=&c=&t=0&s=0001-01-01T00:00:00.0000000+00:00&ts=2025-03-10T05:00:41.9395611+00:00&rwred=0&wls=&wlb=&wle=&ccp=&cpt=&lka=0&lkt=0&aad=0&TH=; _Rwho=u=d&ts=2025-03-10; _SS=SID=13041DB9118960371652081210EB61AA&R=0&RB=0&GB=0&RG=200&RP=0; ipv6=hit=1741586442478&t=4; SRCHHPGUSR=SRCHLANG=en&IG=CAA32D1B4DAA432BB07E8B7D2C398B75&DM=0&BRW=NOTP&BRH=S&CW=340&CH=651&SCW=324&SCH=652&DPR=1.5&UTC=330&PV=19.0.0&HV=1741582842&HVE=CfDJ8GtUudZcSi1Enm88WwQKtCfRf0YY7QymC5L21GSpIRi6lAmVDCAkdGfaULOoRAzF9cOqzhhd1M3X_FitUBiBSDMywV9UIRSJDH3NNyOUgD-JuNIFXvxMhLnBrkTHCVjiYQa9Nkk8eAIdPgC6c1t_Ey9TS88ImtHVtOD2PVKrEoJA&WTS=63877179640',
    }

    params = {
        'q': query_text,
        'form': 'QBLH',
        'sp': '-1',
        'ghc': '1',
        'lq': '0',
        'pq': 'jesus',
        'sc': '12-5',
        'qs': 'n',
        'sk': '',
        'cvid': 'CAA32D1B4DAA432BB07E8B7D2C398B75',
        'ghsh': '0',
        'ghacc': '0',
        'ghpl': '',
    }
    # return query_text
    # query = urllib.parse.quote(query_text)
    url = f"https://www.bing.com/search"

    collect_bing_search_url.append(url)

    res = requests.get(url,headers = headers, params=params)
    soup = BeautifulSoup(res.text, 'html.parser')
    return await operation_harvest_code(soup,id)
```

The `operation_harvest_code` function parses the HTML content of Bing search results to extract relevant data like title, URL, description, and source. The `bing_search_func` constructs the search query and makes the request.

### Compile and Data Processing

This section integrates the scraping functions and processes the collected data.

```python
# Searchable functions
# 1. talent_page_harvest , salary_expert , erieri , world_salaries
# Un Searchable functions
# 2. payscale_harvest_code , salary_explorer , salary_com
```

This comment clarifies which functions are intended for direct scraping versus those that might require different handling.

```python
# input_df = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/LBG_Cost Scraping_03032025.xlsx')
input_df = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/LBG_Cost Scraping_03032025.xlsx')
input_df['id'] = input_df.index
```

This code loads the input data from an Excel file into a pandas DataFrame and adds an 'id' column based on the index.

```python
# key_input_df = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/LBG_Roles with KW.xlsx')
key_input_df = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/LBG_Roles with KW.xlsx')
```

This loads another Excel file containing keywords, likely to enrich the job roles.

```python
input_df =  pd.merge(input_df,key_input_df,on='Job Role',how='left')
```

Merges the main input DataFrame with the keyword DataFrame based on the 'Job Role' column.

```python
input_df.isna().sum()
```

This checks for and displays the count of missing values in each column of the `input_df`.

```python
# input_df = input_df.sample(frac=1).reset_index(drop=True)
```

This commented-out line shows how to shuffle the DataFrame.

```python
# input_df = input_df[input_df['Location'].str.lower().str.contains('bengaluru')]
```

This commented-out line shows how to filter the DataFrame for specific locations.

```python
test_input_df = input_df[0:]
```

Creates a copy of the input DataFrame for testing purposes.

```python
def remove_words(text):
    words_to_remove = ['greater', 'area']
    pattern = r'\b(?:' + '|'.join(re.escape(word) for word in words_to_remove) + r')\b'
    text = re.sub(pattern, '', text, flags=re.IGNORECASE)
    # Remove any extra spaces left after removing words
    text = re.sub(r'\s+', ' ', text).strip()
    return text
```

This function removes specific words like 'greater' and 'area' from text, likely to normalize location names.

```python
test_input_df['Location'] = test_input_df['Location'].progress_apply(lambda x: remove_words(x))
```

Applies the `remove_words` function to the 'Location' column.

```python
test_input_df['Location'] = test_input_df['Location'].apply(lambda x: x.split(',')[0].strip())
```

This cleans the 'Location' column further by taking only the first part before a comma and stripping whitespace.

```python
test_input_df_bing = test_input_df.copy()
test_input_df_bing['source'] = [['salary','salaryexplorer']] * len(test_input_df_bing)
test_input_df_bing = test_input_df_bing.explode('source')
```

This prepares a DataFrame specifically for Bing searches, assigning a list of sources to each row and then expanding it.

```python
test_input_df_bing
```

Displays the DataFrame prepared for Bing searches.

```python
input_details_list = test_input_df[['id','Job Role' ,	'Location',	'Country']].values.tolist()
```

Extracts 'id', 'Job Role', 'Location', and 'Country' into a list of lists for further processing.

```python
len(input_details_list)
```

Shows the number of entries to be processed.

```python
avoid_duplicata_url = []

results = []
async def gather_results(data_list):
  async with aiohttp.ClientSession() as session:
    tasks = []
    for inp_ob in input_details_list:
      # tasks.append(payscale_harvest_code(session, data[0], data[1]))
      role_data = tuple(i.strip() for i in (inp_ob[1],inp_ob[2],inp_ob[3]))
      tasks.append(talent_page_harvest(session, role_data, inp_ob[0]))
      tasks.append(salary_expert(session, role_data,inp_ob[3],inp_ob[0]))
      # tasks.append(salary_com(session, data[0], data[1],data[2]))
      tasks.append(erieri(session, role_data[:-1],inp_ob[3],inp_ob[0]))
      # tasks.append(salary_explorer(session, data[0], data[1],data[2]))
      tasks.append(world_salaries(session, role_data, inp_ob[0]))
      # Append the coroutine itself, not the result of calling it
    for i in tqdm(tasks):
        result = await i
        results.append(result)
result = await gather_results(input_details_list)
```

This is a core part of the scraping process. It uses `aiohttp.ClientSession` to manage multiple asynchronous HTTP requests concurrently for different scraping functions.

```python
get_from_source = pd.json_normalize(results)
```

Normalizes the list of results (which are dictionaries) into a flat DataFrame.

```python
get_from_source
```

Displays the DataFrame containing scraped data from the initial direct scraping attempts.

```python
# get_from_source = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/get_from_source_06-03-2025.xlsx')  # Try odf
```

Commented-out line to load results from an Excel file if needed.

```python
get_from_source.shape
```

Shows the dimensions (rows, columns) of the `get_from_source` DataFrame.

```python
#from source found
from_soufound = get_from_source[get_from_source['avg_salary'].notna()]
from_soufound['type'] = 'from_source'
```

Filters the DataFrame to include only rows where 'avg_salary' is not missing and adds a 'type' column indicating the data was directly scraped.

```python
from_soufound
```

Displays the DataFrame of successfully scraped data.

```python
from_soufound.to_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/get_from_source-10-03-2025.xlsx')
```

Saves the successfully scraped data to an Excel file.

```python
# not_get_souserch =
from_sounot = get_from_source[get_from_source['avg_salary'].isna()][['id', 'source']]
from_sounot_df = pd.merge(from_sounot,test_input_df,on='id',how='left')
```

Filters for rows where 'avg_salary' is missing and merges this with the original input data to identify records that need further processing (e.g., via Bing search).

```python
from_sounot_df.head()
```

Displays the head of the DataFrame containing records that failed to scrape directly.

```python
ready_to_bing_df = pd.concat([from_sounot_df,test_input_df_bing]).sort_values('id')
```

Combines the records that need Bing search with the prepared Bing search data and sorts by 'id'.

```python
ready_to_bing_df.isna().sum()
```

Checks for missing values in the DataFrame ready for Bing search.

```python
query_part = ready_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':[i for i in x['source'].to_list() if i is not None],'keyword':x['Keywords'].values[0],'id':x['id'].values[0]}).to_list()
```

Groups the data by 'id' to create structured query parts for Bing search, including job role, location, country, sources, keywords, and id.

```python
import re

async def redi_extract_urls(url):
    response = requests.get(url, headers=headers)
    raw_string = response.text
    # Regular expression pattern for matching URLs
    url_pattern = r'https?://[^\s]+'
    # Find all URLs in the raw string
    urls = re.findall(url_pattern, raw_string)
    if urls[0]:
        url = urls[0].split('"')[0]
    else:
        url = None
    return url
```

This function is intended to extract URLs from raw HTML text, likely from Bing search results, but it uses `requests.get` within an async context, which might be problematic.

```python
from concurrent.futures import ThreadPoolExecutor
from tqdm.asyncio import tqdm
```

Imports necessary tools for asynchronous operations and progress bars.

```python
def extract_salary_info(data):
    # Initialize an empty list to store the results
    results = []

    # Iterate through the outer list
    for item in data:
        # Check if the item is a list and has content
        if isinstance(item, list) and item:
            for entry in item:
                # Check if the entry is a tuple and has the expected structure
                # Adjust condition to handle tuples of varying lengths
                if isinstance(entry, tuple) and len(entry) >= 6:  # Updated length check
                    # Extract the title and URL using appropriate indices
                    title = entry[0]
                    url = entry[1]
                    id = entry[4]  # Extract ID from index 4
                    role = entry[5]
                    country = entry[6]
                    results.append((title, url, id, role, country))  # Include ID in the result tuple
                else:
                    print(f"Invalid entry: {entry}")  # Print invalid entries for debugging

    return results
```

This function extracts specific information from tuples within a list, likely processing the results from Bing searches. It includes error handling for invalid entries.

```python
def calling_asynfun(task):
    result = asyncio.run(task)
    return result
```

A helper function to run an async task synchronously.

```python
# async def bing_url_clean(url):
#   try:mke_url = url.split('#')[0].strip()
#   except:mke_url = url
#   return mke_url

async def bing_validations_func(query_part):

  bar = tqdm(total=len(query_part), desc="bing_Progress")
  semaphore = asyncio.Semaphore(4)
  collect_result_bing_m = []
  for quer_bing in tqdm(query_part):
    result = await validate_page(quer_bing, bar, semaphore)
    print(result)
    collect_result_bing_m.extend(result)

  # bar = tqdm(total=len(query_part), desc="bing_Progress")
  # semaphore = asyncio.Semaphore(4)
  # collect_result_bing_mtask = [validate_page(quer_bing, bar, semaphore) for quer_bing in query_part]
  # collect_result_bing_m = await asyncio.gather(*collect_result_bing_mtask)

  # print(collect_result_bing_m)

  # validations bing result avoiding duplicate roles
  test_set = []
  collect_result_bing = []

  collect_result_bing_m = extract_salary_info(collect_result_bing_m)

  collect_url = [(await redi_extract_urls(i[1])) for i in collect_result_bing_m if i[1] is not None]

  print(collect_url)

  payscale_task = []
  task = []
  session = aiohttp.ClientSession()

  print(collect_url)
  for i in collect_url:
    url = i[0]
    id = i[1]
    country = i[2]

    if 'salaryexpert' in str(url):
      task.append(salary_expert(session, url,country, id))
    elif 'erieri' in str(url):
      task.append(erieri(session, url,country, id))
    elif 'worldsalaries' in str(url):
      task.append(world_salaries(session, url, id))
    elif ('salary' in str(url)) and ('salaryexplorer' not in str(url)):
      task.append(salary_com(session, url, id))
    elif 'talent' in str(url):
      task.append(talent_page_harvest(session, url, id))
    elif 'salaryexplorer' in str(url):
      task.append(salary_explorer(session, url,id))
    else:
      pass

  final_bing_get_source = []

  print(('len of the collect url',len(collect_url),'length of task', len(task)))

  # Use async for better handling of awaitables
  for url, task_item in tqdm(zip(collect_url, task)):
      # print(url)
      try:
          result = await task_item
          # print(result)
          final_bing_get_source.append([url, result])
      except:
          pass

  return collect_result_bing_m,collect_url,final_bing_get_source
```

This is a complex asynchronous function. It orchestrates the Bing search, extracts URLs, and then attempts to scrape data from those URLs using the previously defined functions. It uses a semaphore to limit concurrent requests.

```python
collect_result_bing,collect_url,final_bing_get_source = await bing_validations_func(query_part)
```

This line executes the Bing search and subsequent scraping process.

```python
final_bing_get_source
```

Displays the results obtained from the Bing search and subsequent scraping.

```python
collect_result_bing_bn  = pd.DataFrame(collect_result_bing)
```

Converts the extracted information from Bing searches into a DataFrame.

```python
collect_result_bing_bn.head()
```

Shows the first few rows of the DataFrame containing Bing search results.

```python
b_sea_sour_out = pd.json_normalize(final_bing_get_source)

# b_sea_sour_out['collect_url'] = [i[0] for i in collect_url]
b_sea_sour_out['type'] = 'bing_search'
```

Normalizes the results from the Bing scraping process and adds a 'type' column.

```python
b_sea_sour_out['res_url'][0]
```

Accesses the response URL from the Bing search results.

```python
b_sea_sour_out.loc[26].values
```

Displays a specific row from the Bing search results DataFrame.

```python
final_out_df = pd.concat([from_soufound,b_sea_sour_out])
```

Combines the data scraped directly with the data obtained from Bing searches.

```python
final_out_df[final_out_df['avg_salary'].notna()].groupby(['id','source']).size().reset_index().sort_values('id').head()
```

Analyzes the combined data, showing counts of scraped results per ID and source.

```python
# final_out_df['collect_url'][0].values
```

Commented-out line to access a specific column.

```python
final_out_df[final_out_df['avg_salary'].isna()].values
```

Shows rows where the average salary is still missing after all scraping attempts.

```python
final_out_mdf = final_out_df[final_out_df['avg_salary'].notna()]
```

Filters the combined DataFrame to keep only rows with a valid average salary.

```python
msa_final_mdf = pd.merge(test_input_df,final_out_mdf,on='id',how='left')
msa_final_mdf['locations_type'] = 'Msa'
```

Merges the filtered scraped data with the original input data and categorizes it as 'Msa' (Metropolitan Statistical Area) based on location type.

```python
msa_final_mdf['type'].value_counts()
```

Shows the distribution of data types ('from_source', 'bing_search') in the 'Msa' category.

```python
msa_final_mdf[msa_final_mdf['symbol'].isna() & msa_final_mdf['crc_code'].isna()].shape
```

Counts records in the 'Msa' category that are missing both currency symbol and code.

```python
msa_final_mdf.groupby(['id','source']).size().reset_index().sort_values('id').head()
```

Groups and counts results by ID and source for the 'Msa' category.

```python
msa_final_mdf.columns
```

Lists all columns in the 'Msa' DataFrame.

```python
msa_final_mdf
```

Displays the 'Msa' DataFrame.

## Country Harvest

This section performs scraping at the country level, which might be broader than city-specific searches.

```python
country_to_bing = test_input_df.drop_duplicates(['Job Role','Country'])
country_to_bing['id'] = range(len(country_to_bing))
```

Prepares data for country-level Bing searches by de-duplicating based on job role and country, and assigning new IDs.

```python
country_to_bing['source'] =  [['salary','salaryexplorer','erieri','worldsalaries','salary.com','talent']] * len(country_to_bing)
country_to_bing_df = country_to_bing.explode('source')
country_to_bing.drop('source',axis=1,inplace=True)
```

Assigns a list of sources to each country-level entry and then explodes it, similar to the Bing preparation earlier.

```python
country_bing_query = country_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':[i for i in x['source'].to_list() if i is not None],'keyword':x['Keywords'].values[0],'id':x['id'].values[0]}).to_list()
```

Creates structured queries for country-level Bing searches.

```python
country_bing_query[0]
```

Displays the first country-level query structure.

```python
C_collect_result_bing,C_collect_url,C_final_bing_get_source = await bing_validations_func(country_bing_query)
```

Executes the Bing search and scraping process for country-level data.

```python
C_collect_result_bing
```

Displays the results from the country-level Bing searches.

```python
if 'title' not in C_final_bing_get_source:
  C_final_bing_get_source = [{'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':None,'source':None,'res_url':None,'month_year':None}]*len(C_final_bing_get_source)
```

Ensures that the `C_final_bing_get_source` has a consistent structure, even if no data is found.

```python
len(C_collect_url)
```

Shows the number of URLs collected from country-level Bing searches.

```python
country_out_df = pd.json_normalize(C_final_bing_get_source)
country_out_df['collect_url'] = [i[0] for i in C_collect_url]
country_out_df['type'] = 'bing_search'
country_out_df['locations_type'] = 'Country'

country_out_df = country_out_df[country_out_df['avg_salary'].notna()]
```

Processes and structures the country-level Bing search results, categorizing them as 'Country' type.

```python
country_out_df
```

Displays the processed country-level Bing search results.

```python
country_out_df = country_out_df[country_out_df['avg_salary'].isna()]
```

Filters out rows with valid average salaries from the country-level Bing results, which seems counter-intuitive if the goal is to collect valid data. This might be a step for identifying failed country-level scrapes.

```python
country_cost_mdf = pd.merge(country_to_bing,country_out_df,on="id",how="left")
```

Merges country-level data with the original input.

```python
country_cost_mdf = country_cost_mdf[country_cost_mdf['avg_salary'].notna()]
```

Filters for country-level results with a valid average salary.

```python
cost_final_out = pd.concat([msa_final_mdf,country_cost_mdf])[['id','title',
       'location', 'symbol', 'avg_salary', 'month_year', 'low_salary',
       'high_salary', 'salary_count', 'source', 'res_url', 'update',
       'crc_code', 'year', 'type', 'collect_url', 'locations_type']]
```

Concatenates the 'Msa' and 'Country' level results and selects relevant columns for the final output.

```python
cost_final_out[cost_final_out['avg_salary'].notna()].head()
```

Displays the head of the final combined DataFrame, filtered for rows with valid average salaries.

```python
def salay_convert_numarical(salary):
  salary = str(salary).lower()
  try:
    if 'k' in salary.lower():
      salary = salary.replace('k','')
      salary = float(salary) * 1000
    elif 'm' in salary.lower():
      salary = salary.replace('m','')
      salary = float(salary) * 1000000
    else:
      salary = float(salary)
  except:
    salary = None
  return salary
```

This function converts salary figures with 'k' (thousands) or 'm' (millions) suffixes into numerical values.

```python
salay_convert_numarical('10000')
```

Tests the `salay_convert_numarical` function.

```python
cost_final_out.columns
```

Lists the columns in the `cost_final_out` DataFrame.

```python
cost_final_out = from_soufound.copy()
```

This line appears to reset `cost_final_out` to only contain data from the initial direct scrape (`from_soufound`), potentially overwriting the combined results.

```python
cost_final_out[ 'avg_salary'] = cost_final_out[ 'avg_salary'].progress_apply(lambda x: salay_convert_numarical(x))
cost_final_out[ 'low_salary'] = cost_final_out[ 'low_salary'].progress_apply(lambda x: salay_convert_numarical(x))
cost_final_out[ 'high_salary'] = cost_final_out[ 'high_salary'].progress_apply(lambda x: salay_convert_numarical(x))
```

Applies the `salay_convert_numarical` function to convert salary columns into numerical format.

```python
def convet_month_year(salary,salary_type):
    if str(salary_type).lower() in ['year','annual']:
      return salary
    elif str(salary_type).lower() == 'month':
      return salary * 12
    else:
      return salary
```

This function standardizes salaries to an annual basis if they are provided as monthly.

```python
cost_final_out[ 'avg_salary'] = cost_final_out.progress_apply(lambda x: convet_month_year(x['avg_salary'],x['month_year']),axis=1)
cost_final_out[ 'low_salary'] = cost_final_out.progress_apply(lambda x: convet_month_year(x['low_salary'],x['month_year']),axis=1)
cost_final_out[ 'high_salary'] = cost_final_out.progress_apply(lambda x: convet_month_year(x['high_salary'],x['month_year']),axis=1)
```

Applies the `convet_month_year` function to standardize all salary figures to annual.

```python
countries = [
    "Afghanistan", "Albania", "Algeria", "Andorra", "Angola", "Antigua and Barbuda", "Argentina", "Armenia",
    "Australia", "Austria", "Azerbaijan", "Bahamas", "Bahrain", "Bangladesh", "Barbados", "Belarus",
    "Belgium", "Belize", "Benin", "Bhutan", "Bolivia", "Bosnia and Herzegovina", "Botswana", "Brazil",
    "Brunei", "Bulgaria", "Burkina Faso", "Burundi", "Cabo Verde", "Cambodia", "Cameroon", "Canada",
    "Central African Republic", "Chad", "Chile", "China", "Colombia", "Comoros", "Congo", "Costa Rica",
    "Croatia", "Cuba", "Cyprus", "Czech Republic", "Democratic Republic of the Congo", "Denmark", "Djibouti",
    "Dominica", "Dominican Republic", "Ecuador", "Egypt", "El Salvador", "Equatorial Guinea", "Eritrea",
    "Estonia", "Eswatini", "Ethiopia", "Fiji", "Finland", "France", "Gabon", "Gambia", "Georgia", "Germany",
    "Ghana", "Greece", "Grenada", "Guatemala", "Guinea", "Guinea-Bissau", "Guyana", "Haiti", "Honduras",
    "Hungary", "Iceland", "India", "Indonesia", "Iran", "Iraq", "Ireland", "Israel", "Italy", "Jamaica",
    "Japan", "Jordan", "Kazakhstan", "Kenya", "Kiribati", "Korea, North", "Korea, South", "Kuwait",
    "Kyrgyzstan", "Laos", "Latvia", "Lebanon", "Lesotho", "Liberia", "Libya", "Liechtenstein", "Lithuania",
    "Luxembourg", "Madagascar", "Malawi", "Malaysia", "Maldives", "Mali", "Malta", "Marshall Islands",
    "Mauritania", "Mauritius", "Mexico", "Micronesia", "Moldova", "Monaco", "Mongolia", "Montenegro",
    "Morocco", "Mozambique", "Myanmar", "Namibia", "Nauru", "Nepal", "Netherlands", "New Zealand",
    "Nicaragua", "Niger", "Nigeria", "North Macedonia", "Norway", "Oman", "Pakistan", "Palau", "Palestine",
    "Panama", "Papua New Guinea", "Paraguay", "Peru", "Philippines", "Poland", "Portugal", "Qatar",
    "Romania", "Russia", "Rwanda", "Saint Kitts and Nevis", "Saint Lucia", "Saint Vincent and the Grenadines",
    "Samoa", "San Marino", "Sao Tome and Principe", "Saudi Arabia", "Senegal", "Serbia", "Seychelles",
    "Sierra Leone", "Singapore", "Slovakia", "Slovenia", "Solomon Islands", "Somalia", "South Africa",
    "South Sudan", "Spain", "Sri Lanka", "Sudan", "Suriname", "Sweden", "Switzerland", "Syria", "Taiwan",
    "Tajikistan", "Tanzania", "Thailand", "Togo", "Tonga", "Trinidad and Tobago", "Tunisia", "Turkey",
    "Turkmenistan", "Tuvalu", "Uganda", "Ukraine", "United Arab Emirates", "United Kingdom", "United States",'USA',
    "Uruguay", "Uzbekistan", "Vanuatu", "Vatican City", "Venezuela", "Vietnam", "Yemen", "Zambia", "Zimbabwe"
]

countries = [i.lower() for i in countries]
```

This creates a list of all country names in lowercase for easy comparison.

```python
def checking_country(locations):
  locations = str(locations).lower()
  if locations == 'none':
    return None
  find_type = any(i for i in countries if i in locations.lower())
  if (find_type) and (',' not in locations):
    return "Counrty"
  else:
    return "Msa"
```

This function attempts to classify a location string as either a 'Country' or 'Msa' (Metropolitan Statistical Area) based on whether it directly matches a country name and doesn't contain a comma (implying a city/region within a country).

```python
cost_final_out['locations_status'] = cost_final_out['location'].progress_apply(checking_country)
```

Applies the `checking_country` function to categorize locations in the `cost_final_out` DataFrame.

```python
cost_final_out.groupby(['locations_status']).size().reset_index()
```

Shows the count of 'Msa' and 'Country' classifications.

```python

cost_final_out[cost_final_out['locations_status']=='Msa'][['location','locations_status','source']].head()
```

Displays examples of locations classified as 'Msa'.

```python
cost_final_out.head()
```

Shows the head of the `cost_final_out` DataFrame with the new 'locations_status' column.

```python
fin_df_cle = pd.merge(input_df,cost_final_out,on="id",how="left")
```

Merges the original input data with the processed scraping results.

```python
fin_df_cle
```

Displays the final merged DataFrame.

```python
fin_df_cle.to_excel(f'/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/Cost Analysis from Secondary Sources Sample Testing Output File {date_time()}.xlsx',index=False)
```

Saves the final processed DataFrame to an Excel file with a timestamp in the filename.

```python

```

```python

```
```

---

```markdown
# Cost Harvest Code

This notebook outlines a Python script designed to harvest cost and salary data from various online sources. It leverages asynchronous programming with `asyncio` and `aiohttp` for efficient web scraping, along with libraries like `BeautifulSoup` for parsing HTML, `pandas` for data manipulation, and `fake_useragent` to simulate realistic browser headers.

## Setup and Imports

This section imports necessary libraries and sets up the environment.

```python
import requests
import asyncio
import aiohttp
import nest_asyncio
import pandas as pd
from bs4 import BeautifulSoup

from tqdm import tqdm
import re
import regex
import urllib

from datetime import datetime, timedelta

# Apply nest_asyncio to allow nested event loops, useful in environments like Jupyter notebooks
nest_asyncio.apply()
# Initialize tqdm for pandas progress bars
tqdm.pandas()

# Function to get current timestamp in a specific format
def date_time(): return (datetime.utcnow() + timedelta(hours=5, minutes=30)).strftime('%Y-%m-%d_%H-%M-%S')
```

## Google Colab Drive Mount

If running in Google Colab, this cell mounts your Google Drive to access files.

```python
from google.colab import drive
drive.mount('/content/drive')
```

## Install Fake-UserAgent

This command installs the `fake-useragent` library, which is used to generate random and realistic User-Agent strings for HTTP requests.

```python
!pip install fake-useragent
```

```python
from fake_useragent import UserAgent
```

## Country Code Mapping

A dictionary mapping country names to their respective ISO 3166-1 alpha-2 codes. This is used to construct URLs for country-specific searches on some websites.

```python
country_codes_dict = { "Brazil": "BR", "China": "CN", "United Kingdom": "GB", "Poland": "PL", "Australia": "AU", "France": "FR", "Colombia": "CO", "Canada": "CA", "Germany": "DE", "Switzerland": "CH", "Sweden": "SE", "Netherlands": "NL", "Hungary": "HU", "Romania": "RO", "United States": "US", "Spain": "ES", "Belgium": "BE", "Italy": "IT", "India": "IN", "Paraguay": "PY", "Bangladesh": "BD", "Argentina": "AR", "Indonesia": "ID", "Türkiye": "TR", "Mexico": "MX", "Portugal": "PT", "Puerto Rico": "PR", "Slovenia": "SI", "Ecuador": "EC", "Denmark": "DK", "Czechia": "CZ", "Pakistan": "PK", "Algeria": "DZ", "Bulgaria": "BG", "Vietnam": "VN", "Japan": "JP", "New Zealand": "NZ", "Nepal": "NP", "Lithuania": "LT", "Egypt": "EG", "Austria": "AT", "Finland": "FI", "Greece": "GR", "Morocco": "MA", "Iran": "IR", "Thailand": "TH", "Peru": "PE", "Angola": "AO", "South Africa": "ZA", "Russia": "RU", "Nigeria": "NG", "Norway": "NO", "Ghana": "GH", "Chad": "TD", "Rwanda": "RW", "Guatemala": "GT", "Mali": "ML", "Singapore": "SG", "Benin": "BJ", "Dominican Republic": "DO", "South Korea": "KR", "Albania": "AL", "Croatia": "HR", "Tunisia": "TN", "Slovakia": "SK", "Jordan": "JO", "Sri Lanka": "LK", "Belarus": "BY", "Venezuela": "VE", "North Macedonia": "MK", "Guinea": "GN", "Botswana": "BW", "Ireland": "IE", "Syria": "SY", "Saudi Arabia": "SA", "Uganda": "UG", "Marshall Islands": "MH", "Chile": "CL", "Cambodia": "KH", "Democratic Republic of the Congo": "CD", "Faroe Islands": "FO", "Sierra Leone": "SL", "Iraq": "IQ", "Bosnia and Herzegovina": "BA", "Zimbabwe": "ZW", "Tanzania": "TZ", "Cayman Islands": "KY", "Cameroon": "CM", "Isle of Man": "IM", "Zambia": "ZM", "Suriname": "SR", "Åland Islands": "AX", "Nicaragua": "NI", "Gibraltar": "GI", "Madagascar": "MG", "Philippines": "PH", "Jersey": "JE", "Fiji": "FJ", "Turkmenistan": "TM", "Lesotho": "LS", "Iceland": "IS", "Laos": "LA", "Kazakhstan": "KZ", "Mozambique": "MZ", "Martinique": "MQ", "Gabon": "GA", "Costa Rica": "CR", "Honduras": "HN", "Oman": "OM", "Latvia": "LV", "Republic of the Congo": "CG", "Armenia": "AM", "Macao": "MO", "Guam": "GU", "Dominica": "DM", "Guyana": "GY", "Seychelles": "SC", "Andorra": "AD", "Serbia": "RS", "Estonia": "EE", "South Sudan": "SS", "El Salvador": "SV", "Maldives": "MV", "Kenya": "KE", "Afghanistan": "AF", "Mauritania": "MR", "Burundi": "BI", "Cyprus": "CY", "Uruguay": "UY", "Panama": "PA", "Yemen": "YE", "Burkina Faso": "BF", "Papua New Guinea": "PG", "Tajikistan": "TJ", "Moldova": "MD", "Trinidad and Tobago": "TT", "Kyrgyzstan": "KG", "Taiwan": "TW", "Ethiopia": "ET", "Comoros": "KM", "Malta": "MT", "Bhutan": "BT", "Mauritius": "MU", "Malaysia": "MY", "French Guiana": "GF", "Eswatini": "SZ", "Senegal": "SN", "Lebanon": "LB", "The Gambia": "GM", "Somalia": "SO", "Georgia": "GE", "Azerbaijan": "AZ", "Uzbekistan": "UZ", "Northern Mariana Islands": "MP", "United Arab Emirates": "AE", "Equatorial Guinea": "GQ", "New Caledonia": "NC", "Bolivia": "BO", "Mongolia": "MN", "Luxembourg": "LU", "Malawi": "MW", "Myanmar (Burma)": "MM", "Niger": "NE", "Israel": "IL", "U.S. Virgin Islands": "VI", "Ukraine": "UA", "Réunion": "RE", "Kuwait": "KW", "Jamaica": "JM", "Sudan": "SD", "Namibia": "NA", "American Samoa": "AS", "Libya": "LY", "Cabo Verde": "CV", "Bahrain": "BH", "Greenland": "GL", "Guernsey": "GG", "Guadeloupe": "GP", "San Marino": "SM", "Saint Lucia": "LC", "Liberia": "LR", "Montenegro": "ME", "Brunei": "BN", "Curaçao": "CW", "The Bahamas": "BS", "Palau": "PW", "Cuba": "CU", "Micronesia": "FM", "Haiti": "HT", "Turks and Caicos Islands": "TC", "Liechtenstein": "LI", "Aruba": "AW", "Barbados": "BB", "Togo": "TG", "Qatar": "QA", "Hong Kong": "HK", "Bermuda": "BM", "Monaco": "MC", "British Virgin Islands": "VG", "Saint Vincent and the Grenadines": "VC" }

# Asynchronous function to get country code
async def country_codes_fun(country):
    country = country.strip().title()  # Normalize country name input
    if country in country_codes_dict:
        return country_codes_dict[country]
    else:
        return 'None'
```

```python
# Example usage of the country_codes_fun
await country_codes_fun('United kingdom')
```

```python
# List to store URLs that have already been processed to avoid duplicates
avoid_duplicata_url = []
```

### Talent.com Scraping

This section defines a function to scrape salary data from Talent.com.

```python
# Asynchronous function to harvest data from Talent.com
async def talent_page_harvest(session,input,id):
    # Check if the input is a URL or a tuple of role, city, country
    if '//' not in input:
      role, city , country = input
      locaio_dec = city.lower().replace(' ', '+').replace(',','').strip()
      role_dec = role.lower().replace(' ', '+').replace(',','').strip()
      country_codes = await country_codes_fun(country)
      if 'US'==country_codes:
        country_codes = 'www'
        url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}&location={locaio_dec}"
      else:
        url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}"
    else:
      url = input

    # Process URL only if it hasn't been seen before
    if url not in avoid_duplicata_url:
        # avoid_duplicata_url.append(url) # Uncomment to track visited URLs within the function
        main_headers = {"authority": "www.talent.com",
                        "method": "GET",
                        "User-Agent":'Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.0.0 Safari/537.36'}
        source = 'talent'
        try:
            # Make the asynchronous GET request
            async with session.get(url,headers = main_headers) as response:
              soup = BeautifulSoup(await response.text(),'lxml')
              res_url = response.url
              # Data extraction from the parsed HTML
              title_ob = soup.find('h1','c-section__header-title').text.strip(' \n')
              title = re.split(': Average| Average',title_ob,flags=re.IGNORECASE)[0].strip()

              try:locations = re.split('salary in the|salary in|salary',str(title_ob.lower().split('average')[1]))[1].strip().split(',')[0]
              except:locations = None

              salary_details = re.findall('(.?)(\d+)(\w+)',re.sub(r'[ \/\n,]', '', soup.find('div',class_="l-card__mainNumber").text))[0]

              avg_salary = salary_details[1]
              symbol = salary_details[0]
              month_year = salary_details[-1]

              try:
                  low_salary = soup.find('div',class_="l-card__stats--lowLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
                  low_salary = re.sub(r'[^\d.]', '', low_salary)
              except:low_salary = None
              try:
                  high_salary = soup.find('div',class_="l-card__stats--highLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
                  high_salary = re.sub(r'[^\d.]', '', high_salary)
              except:high_salary = None
              try:salay_count = re.findall('\d+',soup.find('div',class_="c-card__stats-based").text)[0]
              except:salay_count = None

              dict_result = {'title':title,'location':locations,'symbol':symbol,'avg_salary':avg_salary,'month_year':month_year,'low_salary':low_salary,'high_salary':high_salary,'id':id,'salary_count':salay_count,'source':source,'res_url':res_url}
              return dict_result
        except:
          # Return None values if an error occurs during scraping
          return {'title':None,'location':None,'symbol':None,'avg_salary':None,'month_year':None,'low_salary':None,'high_salary':None,'id':id,'salary_count':None,'source':source,'res_url':None}

# Initialize an asynchronous client session
session = aiohttp.ClientSession()
# Example usage: Scrape salary for 'software development engineer' in South Africa
result = await talent_page_harvest(session,'https://za.talent.com/salary?job=software+development+engineer',0)
```

```python
# Display the result of the Talent.com scraping
result
```

### Salary Explorer Scraping

This section defines a function to scrape salary data from SalaryExplorer.com.

```python
# Asynchronous function to harvest data from SalaryExplorer.com
async def salary_explorer(session,url,id):
    # Process URL only if it hasn't been seen before
    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'salary explorer'
        async with session.get(url, headers=header) as response:
            status = response.status
            try:
                res_url = response.url
                html = await response.text()
                soup = BeautifulSoup(html, 'lxml')
                # Extracting job title and location from the heading
                heading = soup.find('h1').text
                job, country_year = re.split('Average Salary in|Average Salaries in',heading.strip())
                country_year_parts = country_year.strip().split()
                year = country_year_parts.pop()
                country = ' '.join(country_year_parts)

                # Extracting salary details
                sal_block = soup.find('div', class_="salaryblock floatedsalary shadow-light")
                sal_term = sal_block.find('div', style="font-size:.8rem;margin-bottom:2px").b.text
                sal_term = sal_term.split()[1]
                if sal_term.endswith('ly'):
                    sal_term = sal_term[:-2]
                mth_salary = sal_block.find('div', style="font-size:2.2rem").span.text
                sal_code = sal_block.find('div', style="font-size:2.2rem").find('span', style="color:#1da1f2").text
                low_sal = sal_block.find('span', class_="lowest").b.text
                high_sal = sal_block.find('span', class_="highest").b.text

                return {'title':job,'location':country,'year':year,'month_year':sal_term,'crc_code':sal_code,'avg_salary':mth_salary,'low_salary':low_sal,'high_salary':high_sal,'id':id,'source':source,'res_url':res_url}
            except:
                # Return None values if an error occurs
                return {'title':None,'location':None,'year':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

# Example usage: Scrape salary data from a SalaryExplorer URL
result = await salary_explorer(session,'https://www.salaryexplorer.com/average-salary-wage-comparison-sydney-software-engineer-t87j836',0)
```

```python
# Display the result of the SalaryExplorer scraping
result
```

### Salary Expert Scraping

This section defines a function to scrape salary data from SalaryExpert.com.

```python
# Asynchronous function to harvest data from SalaryExpert.com
async def salary_expert(session,input,country, id):
        if 'http' in input:
            url = input
            city = country # If input is a URL, 'country' parameter is treated as city
        else:
            role, city, country = input
            role = role.strip().replace(' ', '-').lower()
            city_str = city.strip().replace(' ', '-').lower().replace(',','')
            url = f'https://www.salaryexpert.com/salary/job/{role}/{city_str}'

        # Process URL only if it hasn't been seen before
        if url not in avoid_duplicata_url:
            avoid_duplicata_url.append(url)
            usr_agnt = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
            source = 'salary expert'
            async with session.get(url, headers=usr_agnt) as response:
                res_url = response.url
                status = response.status
                try:
                    soup = BeautifulSoup(await response.text(), 'lxml')
                    # Navigate through breadcrumbs to find relevant links
                    link_column = soup.find('div', class_="breadcrumbs")
                    key_find = link_column.find_all('li')

                    # Attempt to find the correct city/location link
                    data = [i.a['href'] if i.a else i.text.strip() for i in key_find if i.text.strip().lower() in city.lower() or city.lower() in i.text.strip().lower()]
                    if data and 'http' in data[0]:
                        url = data[0]
                        # If a more specific URL is found, re-scrape
                        async with session.get(url, headers=usr_agnt) as response:
                            soup = BeautifulSoup(await response.text(), 'lxml')

                    loc_city = link_column.find_all('li')[-1].text.strip()
                    section = soup.find('div', class_="card overview-card")
                    date_updated = link_column.find('span', string=lambda t: t and "Last Updated" in t).text
                    date_updated = date_updated.split(':')[1].strip()
                    title = section.find('div', class_="card-header").h1.text
                    divider = section.find('div', class_="base").h2.text
                    base_salary = divider.strip().replace(',','')

                    currency_code = re.search(r'\(\w+\)', base_salary).group().strip('()')
                    sal_symbol = re.match(r'^\D', base_salary).group()
                    avg_sal_amt = re.sub(r'[^\d.]', '', base_salary)
                    time_period = re.search(r'/(\w+)', base_salary).group(1)

                    # Extract hourly, bonus, and range salary data
                    hour_card = section.find('div', class_="hourly").h3#.text.strip()
                    hr_salary = hour_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                    hr_salary = re.sub(r'[^\d.]', '', hr_salary)
                    hr_time = hour_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                    bonus_card = section.find('div', class_="bonus").h3
                    bonus_salary = bonus_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                    bonus_salary = re.sub(r'[^\d.]', '', bonus_salary)
                    bonus_time = bonus_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                    range_sal = soup.find('div', class_="chart-container")["data-avgjson"].strip('[]')
                    range_sal = eval(range_sal)
                    entry_sal = range_sal['Entry']
                    senior_sal = range_sal['Senior']

                    return {'title':title,'location':loc_city,'update':date_updated,'month_year':time_period,'crc_code':currency_code,'avg_salary':avg_sal_amt,'low_salary':entry_sal,'high_salary':senior_sal,'id':id,'source':source,'res_url':res_url}
                except:
                    # Return None values if an error occurs
                    return {'title':None,'location':None,'update':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

# Example usage: Scrape salary data for 'software developer' in 'india'
result = await salary_expert(session,'https://www.salaryexpert.com/salary/job/software-developer/india','india',0)
```

```python
# Display the result of the SalaryExpert scraping
result
```

#### Salary.com Scraping

This section defines a function to scrape salary data from Salary.com.

```python
# Asynchronous function to harvest data from Salary.com
async def salary_com(session,url,id):

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        sal_dict = dict()
        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'salary.com'
        id = id
        try:
            async with session.get(url, headers=header) as response:
                status = response.status
                res_url = response.url
                if status == 200:
                  soup = BeautifulSoup(await response.text(), 'lxml')
                  title = soup.find('h1').text.split('Salary in')[0].strip()
                  location = soup.h1.find('span', id="header_location").text.strip()
                  avg_sal = soup.find('div', class_="sa-salaryrange-bar-value").text.strip().replace(',','')
                  salary_detail = soup.find('div', class_="padding-left15 padding-right5").text.replace('\n','').replace(',','')

                  try: crc_code = re.findall(r'\Salary(\w+)?(.?)(\d+)', salary_detail)[0][0]
                  except: crc_code = None
                  try: symbol = re.findall(r'\Salary(\w+)?(.?)(\d+)', salary_detail)[0][1]
                  except: symbol = None

                  avg_salary = re.findall(r'(\d+)', avg_sal)[0]
                  low_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-min").text.strip())
                  high_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-max").text.strip())

                  month_year = 'year'

                  return {'title':title,'location':location,'crc_code':crc_code,'symbol':symbol,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url,'month_year':month_year}
                else:
                  # Return None values if status code is not 200
                  return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':res_url,'month_year':None}
        except:
            # Return None values if an error occurs
            return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None,'month_year':None}

# Example usage: Scrape salary data for 'software engineer i' in India
result = await salary_com(session,'https://www.salary.com/research/in-salary/benchmark/software-engineer-i-salary/in',0)
```

```python
# Display the result of the Salary.com scraping
result
```

#### Economic Research Institute Scraping

This section defines a function to scrape salary data from ERI Economic Research Institute (erieri.com).

```python
# Asynchronous function to harvest data from erieri.com
async def erieri(session,input, country,id):
        sal_dict = dict()
        city_map_check = False
        if '//' in input:
            url = input
            city = country # If input is a URL, 'country' parameter is treated as city
        else:
            city_map_check = True
            role, city = input
            role = role.replace(' ', '-').lower()
            if city == country:
                city_str = ''
            else:
                city_str = city.replace(' ', '-').lower().split(',')[0].strip()
            country = country.strip().replace(' ', '-').lower()

            url = f'https://www.erieri.com/salary/job/{role}/{country}/{city_str}'

        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'erieri'

        if url not in avoid_duplicata_url:
            avoid_duplicata_url.append(url)
            async with session.get(url, headers=header) as response:
                status = response.status
                res_url = response.url
                sal_dict['id'] = id
                sal_dict['status'] = status
                try:
                    soup = BeautifulSoup(await response.text(), 'lxml')
                    # If scraping a general country URL, need to find specific city pages
                    if city_map_check:
                        section = soup.find('div', class_="row non-mobile")
                        path_section = section.find('div', class_="col-md-12")
                        key_find = section.find_all('li')
                        data = [i.a['href'] if i.a else i.text.strip(' \n>') for i in key_find if i.text.strip(' \n>').lower() in city.lower() or city.lower() in i.text.strip(' \n>').lower()]
                        if data:
                            if 'http' in data[0]:
                                url = data[0]
                                async with session.get(url, headers=header) as response:
                                    soup = BeautifulSoup(await response.text(), 'lxml')
                            else:
                                soup = soup
                        else:
                            soup = soup
                    section = soup.find('div', class_="row non-mobile")
                    h1_tag = soup.find('h1')
                    title = h1_tag.find('span', class_="job-title").get_text(strip=True)
                    if title.endswith('Salary'):
                        title = title.replace('Salary', '').strip()
                    [h.extract() for h in h1_tag.find_all('span')]
                    locate = h1_tag.get_text(strip=True).lstrip('in ')

                    sal_panel = soup.find('div', class_="average-pay-panel")
                    sal_part = sal_panel.find('div', class_="aln-ctr annual-salary-label")
                    avg_sal_part = sal_part.h2.text.strip()
                    crc_code = ''.join(re.findall(r'[A-Z]+', avg_sal_part))
                    symbol = ''.join(regex.findall(r'\p{Sc}', avg_sal_part))

                    salary_details_desc = soup.find('div', class_="aln-lt").text.replace('\n', '').replace(',', '').strip()

                    month_year = re.findall(f'\w+\d+ a (\w+)',salary_details_desc,re.IGNORECASE)[0]

                    avg_salary = re.sub(r'[^\d.]', '', avg_sal_part)
                    update = section.find('div', class_="col-md-4").text.split(':')[1].strip()
                    sal_recap = soup.find('div', id="salaryRecapPanel").p.text
                    content = re.findall(r'is between\s*(.*?)\s*\.', sal_recap, re.DOTALL)
                    cleaned_text_list = [re.sub(r'[^\w.]', '', text) for text in content]
                    low_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[0])
                    high_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[1])
                    return {'title':title,'location':locate,'crc_code':crc_code,'symbol':symbol,'month_year':month_year,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'update':update,'source':source,'res_url':res_url}
                except:
                    # Return None values if an error occurs
                    return {'title':None,'location':None,'crc_code':None,'symbol':None,'month_year':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'update':None,'source':source,'res_url':None}

# Example usage: Scrape salary data for 'IT software engineer' in Malaysia (using Australia as a placeholder for country argument if input is a URL)
session = aiohttp.ClientSession()
result = await erieri(session,'https://www.erieri.com/salary/job/it-software-engineer/malaysia','Australia',1)
```

```python
# Display the result of the ERI Economic Research Institute scraping
result
```

#### WorldSalaries.com Scraping

This section defines a function to scrape salary data from WorldSalaries.com.

```python
# List to store URLs that have already been processed to avoid duplicates
avoid_duplicata_url = []

# Asynchronous function to harvest data from WorldSalaries.com
async def world_salaries(session,input,id):
    if 'http' in input:
        url = input
    else:
      role, city , country = input
      role = role.strip().replace(' ', '-').lower()
      country = country.replace(' ', '-').lower()
      url = f'https://worldsalaries.com/average-{role}-salary-in-{country}/'
    source = 'worldsalaries'
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        async with session.get(url, headers=header) as response:
            print(response.url)
            status = response.status
            res_url = response.url
            sal_dict = dict()
            sal_dict['id'] = id
            sal_dict['status']= status
            if status == 200:
                soup = BeautifulSoup(await response.text(), 'lxml')
                section = soup.find('div', class_="salary-summary box px-5").find_all('div', class_="columns mb-0")
                h1_find = soup.find('h1').text.strip()
                title = h1_find.split('Salary in')[0].strip()
                year = re.search(r'\b\d{4}\b', h1_find).group()
                avg_salary = section[0].find_all('span')[1].text.strip().replace(',','').split()[0]
                low_salary = section[1].find_all('span')[1].text.strip().replace(',','').split()[0]
                high_salary = section[2].find_all('span')[1].text.strip().replace(',','').split()[0]
                crc_code = section[2].find_all('span')[1].text.strip().replace(',','').split()[1]

                month_year = 'year'

                return {'title':title,'year':year,'crc_code':crc_code,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url,'month_year':month_year}
            else:
                # Return None values if status code is not 200
                return {'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None,'month_year':None}

# Example usage: Scrape salary data for 'data analyst' in India
session = aiohttp.ClientSession()
result1 = await world_salaries(session,'https://worldsalaries.com/average-data-analyst-salary-in-india/',0)
```

```python
# Display the result of the WorldSalaries.com scraping
result1
```

### Bing Search Integration

This section integrates Bing search to find relevant salary data sources when direct scraping fails or to supplement existing data.

```python
# Define headers for Bing search requests
headers = {
    'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
    'accept-language': 'en-US,en;q=0.9,en-IN;q=0.8,ta;q=0.7',
    'avail-dictionary': 'pMvQ2kEO',
    'cache-control': 'max-age=0',
    'ect': '4g',
    'priority': 'u=0, i',
    'sec-ch-ua': '"Not A(Brand";v="8", "Chromium";v="132", "Microsoft Edge";v="132"',
    'sec-ch-ua-arch': '"x86"',
    'sec-ch-ua-bitness': '"64"',
    'sec-ch-ua-full-version': '"132.0.2957.127"',
    'sec-ch-ua-full-version-list': '"Not A(Brand";v="8.0.0.0", "Chromium";v="132.0.6834.111", "Microsoft Edge";v="132.0.2957.127"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-model': '""',
    'sec-ch-ua-platform': '"Windows"',
    'sec-ch-ua-platform-version': '"19.0.0"',
    'sec-fetch-dest': 'document',
    'sec-fetch-mode': 'navigate',
    'sec-fetch-site': 'none',
    'sec-fetch-user': '?1',
    'sec-ms-gec': 'AC81AF6AD88501C2F6376F4159083E316022C9C9C7EC1E66079AEC051A5E002B',
    'sec-ms-gec-version': '2-243.1.3068.127',
    'upgrade-insecure-requests': '1',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/132.0.0.0 Safari/537.36 Edg/132.0.0.0',
    'x-client-data': 'eyIxIjoiMCIsIjIiOiIwIiwiMyI6IjAiLCI0IjoiNjYxNzM1ODE5MTk0MTE3NDc4OSIsIjYiOiJzdGFibGUiLCI5IjoiZGVza3RvcCJ9',
    'x-edge-shopping-flag': '1',
}
```

```python
# Function to parse search results from Bing
async def operation_harvest_code(soup, id):
    try:
        datas = []
        source = None
        # Iterate through each search result item
        for i in soup.find("ol", id="b_results").find_all("li"):
            try:
                title = i.find("h2").find("a").text
                titel_url = i.find("a", class_="tilk").get("href")
            except:
                title = titel_url = None
            try:
                source = i.find("div", class_="tptt").text
            except:
                source = None
            try:
                desc = i.find("div", class_="b_caption").text.strip()
            except:
                desc = None

            if title != None:
                datas.append((title, titel_url, desc, source, id))

    except:
        # Return None if no results are found or an error occurs
        datas = [(None, None, None, None, id)]
    return datas

# List to store collected Bing search URLs
collect_bing_search_url = []
# Asynchronous function to perform Bing searches and parse results
async def bing_search_func(id , role, location, country ,source , conditions):

    query_text = f"'{role} in {location},{country}' {' OR '.join(f'{i}.com' for i in source)}"
    query = urllib.parse.quote(query_text)
    url = f"https://www.bing.com/search?q={query}"

    collect_bing_search_url.append(url)
    params = {
          'q': query,
          'form': 'ANNH02',
          'refig': '5MpjerGhNgW12bC0gRsxMeFMYKD2IOC9',
          'pc': 'HCTS',
      }
    # Use requests here as it's not in an async context for the initial search
    res = requests.get(url,headers = headers, params=params)
    soup = BeautifulSoup(res.text, 'html.parser')

    return await operation_harvest_code(soup,id)

# Function to validate search results and initiate scraping from found URLs
async def validate_page(role_data):

    conditions = role_data['keyword']
    rolse_names = role_data['job_role']

    conditions_check = f"""{conditions}"""
    contions_case = conditions_check.replace("OR",",").replace("AND",",").replace("NOT",",")
    rolse_names = eval(contions_case)
    id , role, location, country ,source , conditions = role_data['id'] , role_data['job_role'] , role_data['location'] , role_data['country'] , role_data['source'] , role_data['keyword']
    split_source =[source[i:i + 1] for i in range(0, len(source), 1)]

    result_list = []
    for i in split_source:
        results = await bing_search_func(id , role, location, country ,i , conditions)
        result_list.extend(results)

    listofroles = []
    for i in rolse_names[0][0]:
      for j in rolse_names[0][1]:
        listofroles.append(f"{i.strip()} {j.strip()}")


    source = ['salary','salaryexplorer','erieri','worldsalaries','salary.com','talent']

    matches_result = []
    for role in listofroles:
      for result in result_list:
        if role.lower() in str(result[0]).lower(): # Match Case
          if any(role_key.lower() in role.lower() for role_key in rolse_names[-1])==False: # Not Match Case
            if any(domain in result[1].lower().replace(' ','') for domain in source):
              matches_result.append(result+(role,))

    return [(*matc, country.strip()) for matc in matches_result]
```

### Compile and Data Processing

This section orchestrates the entire data harvesting process, from initial data loading to compiling results from various sources and Bing searches.

```python
# Searchable functions: talent_page_harvest, salary_expert, erieri, world_salaries
# Un-searchable functions (may not be directly called by URL pattern matching):
# payscale_harvest_code, salary_explorer, salary_com
```

```python
# Load input data from an Excel file
input_df = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/LBG_Cost Scraping_03032025.xlsx')
input_df['id'] = input_df.index
```

```python
# Display the loaded DataFrame
input_df
```

```python
# Optional: Shuffle the DataFrame for random processing
# input_df = input_df.sample(frac=1).reset_index(drop=True)
```

```python
# Optional: Filter DataFrame for specific locations
# input_df = input_df[input_df['Location'].str.lower().str.contains('bengaluru')]
```

```python
# Create a test DataFrame for processing
test_input_df = input_df[0:]
```

```python
# Function to remove specific words from location strings
def remove_words(text):
    words_to_remove = ['greater', 'area']
    pattern = r'\b(?:' + '|'.join(re.escape(word) for word in words_to_remove) + r')\b'
    text = re.sub(pattern, '', text, flags=re.IGNORECASE)
    # Remove any extra spaces left after removing words
    text = re.sub(r'\s+', ' ', text).strip()
    return text
```

```python
# Apply the word removal function to the 'Location' column
test_input_df['Location'] = test_input_df['Location'].progress_apply(lambda x: remove_words(x))
# Extract the first part of the location string (assuming it's the primary city)
test_input_df['Location'] = test_input_df['Location'].apply(lambda x: x.split(',')[0].strip())
```

```python
# Prepare DataFrame for Bing search, duplicating rows for each source
test_input_df_bing = test_input_df.copy()
test_input_df_bing['source'] = [['salary','salaryexplorer']] * len(test_input_df_bing)
test_input_df_bing = test_input_df_bing.explode('source')
```

```python
# Display the Bing search preparation DataFrame
test_input_df_bing
```

```python
# Convert relevant columns to a list of tuples for processing
input_details_list = test_input_df[['id','Job Role' ,	'Location',	'Country']].values.tolist()
```

```python
# Display the number of input details to process
len(input_details_list)
```

```python
# Reset avoid_duplicata_url before starting new scraping phase
avoid_duplicata_url = []

# Asynchronous function to gather results from all specified sources
async def gather_results(data_list):
  async with aiohttp.ClientSession() as session:
    tasks = []
    for inp_ob in input_details_list:
      # Append tasks for each scraping function
      # tasks.append(payscale_harvest_code(session, data[0], data[1])) # commented out, likely not implemented here
      role_data = tuple(i.strip() for i in (inp_ob[1],inp_ob[2],inp_ob[3]))
      tasks.append(talent_page_harvest(session, role_data, inp_ob[0]))
      # tasks.append(salary_expert(session, role_data,inp_ob[3],inp_ob[0])) # commented out for brevity/focus
      # tasks.append(salary_com(session, data[0], data[1],data[2])) # commented out for brevity/focus
      tasks.append(erieri(session, role_data[:-1],inp_ob[3],inp_ob[0]))
      # tasks.append(salary_explorer(session, data[0], data[1],data[2])) # commented out, likely not implemented here
      tasks.append(world_salaries(session, role_data, inp_ob[0]))
      # Append the coroutine itself, not the result of calling it
    # Execute all tasks concurrently and collect results
    results = [await task for task in tqdm(tasks)]  # Await each coroutine in the list
  return results

# Execute the gathering of results
result = await gather_results(input_details_list)
```

```python
# Normalize the results into a Pandas DataFrame
get_from_source = pd.json_normalize(result)
```

```python
# Display the columns of the DataFrame
get_from_source.columns
```

```python
# Filter for rows where 'avg_salary' is not NaN (i.e., data was successfully scraped)
from_soufound = get_from_source[get_from_source['avg_salary'].notna()]
from_soufound['type'] = 'from_source'
```

```python
# Identify rows where 'avg_salary' is NaN (scraping failed)
from_sounot = get_from_source[get_from_source['avg_salary'].isna()][['id', 'source']]
# Merge with the original test_input_df to get full details for these failed scrapes
from_sounot_df = pd.merge(from_sounot,test_input_df,on='id',how='left')
```

```python
# Display the head of the DataFrame for failed scrapes
from_sounot_df.head()
```

```python
# Concatenate successfully scraped data with data that needs Bing search
ready_to_bing_df = pd.concat([from_sounot_df,test_input_df_bing]).sort_values('id')
```

```python
# Display the head of the combined DataFrame ready for Bing search
ready_to_bing_df.head()
```

```python
# Group data by 'id' to prepare structured queries for Bing search
query_part = ready_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':[i for i in x['source'].to_list() if i is not None],'keyword':x['Keyword'].values[0],'id':x['id'].values[0]}).to_list()
```

```python
# Display the first query part structure
query_part[0]
```

```python
import re

# Function to extract the main URL from a given URL (removes fragments)
async def redi_extract_urls(url):
    response = requests.get(url, headers=headers)
    raw_string = response.text
    # Regular expression pattern for matching URLs
    url_pattern = r'https?://[^\s]+'
    # Find all URLs in the raw string
    urls = re.findall(url_pattern, raw_string)
    return urls[0]

# Asynchronous function to perform Bing searches and process results
async def bing_validations_func(query_part):
  collect_result_bing_m = []
  for quer_bing in tqdm(query_part):
    result = await validate_page(quer_bing)
    print(result)
    collect_result_bing_m.extend(result)

  # Collect URLs from Bing search results and prepare tasks for scraping
  collect_url = [(await redi_extract_urls(i[1]),i[-3],i[-1]) for i in collect_result_bing_m]

  payscale_task = []
  task = []
  session = aiohttp.ClientSession()
  for i in collect_url:
    url = i[0]
    id = i[1]
    country = i[2]

    # Determine which scraping function to use based on the URL domain
    if 'salaryexpert' in str(url):
      task.append(salary_expert(session, url,country, id))
    elif 'erieri' in str(url):
      task.append(erieri(session, url,country, id))
    elif 'worldsalaries' in str(url):
      task.append(world_salaries(session, url, id))
    elif ('salary' in str(url)) and ('salaryexplorer' not in str(url)):
      task.append(salary_com(session, url, id))
    elif 'talent' in str(url):
      task.append(talent_page_harvest(session, url, id))
    elif 'salaryexplorer' in str(url):
      task.append(salary_explorer(session, url,id))
    else:
      pass

  print(('task lenghtn', len(task)))

  final_bing_get_source = []
  # Execute the scraping tasks concurrently
  for i in tqdm(task):
    final_bing_get_source.append(await i)

  return collect_result_bing_m,collect_url,final_bing_get_source

# Execute the Bing validation and scraping process
collect_result_bing,collect_url,final_bing_get_source = await bing_validations_func(query_part)
```

```python
# Display the first result from Bing validation
collect_result_bing[0]
```

```python
# Convert Bing search results to a DataFrame
collect_result_bing_bn  = pd.DataFrame(collect_result_bing)
```

```python
# Display the head of the Bing results DataFrame
collect_result_bing_bn.head()
```

```python
# Normalize the scraped data from Bing sources
b_sea_sour_out = pd.json_normalize(final_bing_get_source)

b_sea_sour_out['type'] = 'bing_search'
```

```python
# Display the first 'res_url' from Bing results
b_sea_sour_out['res_url'][0]
```

```python
# Display a specific row from Bing results
b_sea_sour_out.loc[26].values
```

```python
# Concatenate the successfully scraped data with the data obtained from Bing search
final_out_df = pd.concat([from_soufound,b_sea_sour_out])
```

```python
# Group by 'id' and 'source' to count the number of successful scrapes per job role and source
final_out_df[final_out_df['avg_salary'].notna()].groupby(['id','source']).size().reset_index().sort_values('id').head()
```

```python
# Display rows from the final DataFrame where 'avg_salary' is NaN
final_out_df[final_out_df['avg_salary'].isna()].values
```

```python
# Filter the final DataFrame to include only rows with a valid 'avg_salary'
final_out_mdf = final_out_df[final_out_df['avg_salary'].notna()]
```

```python
# Merge the original input data with the final scraped data
msa_final_mdf = pd.merge(test_input_df,final_out_mdf,on='id',how='left')
msa_final_mdf['locations_type'] = 'Msa'
```

```python
# Count the types of sources in the MSA data
msa_final_mdf['type'].value_counts()
```

```python
# Check the shape of MSA data where both 'symbol' and 'crc_code' are missing
msa_final_mdf[msa_final_mdf['symbol'].isna() & msa_final_mdf['crc_code'].isna()].shape
```

```python
# Group MSA data by 'id' and 'source' to count entries
msa_final_mdf.groupby(['id','source']).size().reset_index().sort_values('id').head()
```

```python
# Display the columns of the MSA final DataFrame
msa_final_mdf.columns
```

```python
# Display the MSA final DataFrame
msa_final_mdf
```

## Country Harvest

This section focuses on harvesting country-level salary data, likely by performing broader searches.

```python
# Prepare data for country-level Bing searches, dropping duplicates based on Job Role and Country
country_to_bing = test_input_df.drop_duplicates(['Job Role','Country'])
country_to_bing['id'] = range(len(country_to_bing))
```

```python
# Assign all potential sources to each country-level search entry
country_to_bing['source'] =  [['salary','salaryexplorer','erieri','worldsalaries','salary.com','talent']] * len(country_to_bing)
country_to_bing_df = country_to_bing.explode('source')
country_to_bing.drop('source',axis=1,inplace=True)
```

```python
# Generate Bing query parts for country-level searches
country_bing_query = query_part = country_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':[i for i in x['source'].to_list() if i is not None],'keyword':x['Keyword'].values[0],'id':x['id'].values[0]}).to_list()
```

```python
# Display the first country-level Bing query structure
country_bing_query[0]
```

```python
# Execute the Bing validation and scraping process for country-level data
C_collect_result_bing,C_collect_url,C_final_bing_get_source = await bing_validations_func(country_bing_query)
```

```python
# Display the results from country-level Bing validation
C_collect_result_bing
```

```python
# Handle cases where C_final_bing_get_source might be empty or missing 'title'
if 'title' not in C_final_bing_get_source:
  C_final_bing_get_source = [{'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':None,'source':None,'res_url':None,'month_year':None}]*len(C_final_bing_get_source)
```

```python
# Normalize and process country-level Bing search results
country_out_df = pd.json_normalize(C_final_bing_get_source)
country_out_df['collect_url'] = [i[0] for i in C_collect_url]
country_out_df['type'] = 'bing_search'
country_out_df['locations_type'] = 'Country'

# Filter for rows with valid average salary
country_out_df = country_out_df[country_out_df['avg_salary'].notna()]
```

```python
# Display the processed country-level Bing results
country_out_df
```

```python
# Filter out rows where 'avg_salary' is NaN
country_out_df = country_out_df[country_out_df['avg_salary'].isna()]
```

```python
# Merge country-level results with the original country data
country_cost_mdf = pd.merge(country_to_bing,country_out_df,on="id",how="left")
```

```python
# Filter for country-level results with a valid average salary
country_cost_mdf = country_cost_mdf[country_cost_mdf['avg_salary'].notna()]
```

```python
# Concatenate MSA and Country level results into a final DataFrame
cost_final_out = pd.concat([msa_final_mdf,country_cost_mdf])[['id','title',
       'location', 'symbol', 'avg_salary', 'month_year', 'low_salary',
       'high_salary', 'salary_count', 'source', 'res_url', 'update',
       'crc_code', 'year', 'type', 'collect_url', 'locations_type']]
```

```python
# Display the head of the final compiled DataFrame with valid average salaries
cost_final_out[cost_final_out['avg_salary'].notna()].head()
```

### Salary Conversion Functions

These functions are used to convert salary figures into numerical formats and normalize them to an annual basis.

```python
# Function to convert salary strings (e.g., '10k', '5M') to numerical values
def salay_convert_numarical(salary):
  salary = str(salary).lower()
  try:
    if 'k' in salary.lower():
      salary = salary.replace('k','')
      salary = float(salary) * 1000
    elif 'm' in salary.lower():
      salary = salary.replace('m','')
      salary = float(salary) * 1000000
    else:
      salary = float(salary)
  except:
    salary = None
  return salary
```

```python
# Example usage of numerical salary conversion
salay_convert_numarical('10000')
```

```python
# Display the columns of the final DataFrame before salary conversion
cost_final_out.columns
```

```python
# Apply numerical conversion to 'avg_salary', 'low_salary', and 'high_salary' columns
cost_final_out[ 'avg_salary'] = cost_final_out[ 'avg_salary'].progress_apply(lambda x: salay_convert_numarical(x))
cost_final_out[ 'low_salary'] = cost_final_out[ 'low_salary'].progress_apply(lambda x: salay_convert_numarical(x))
cost_final_out[ 'high_salary'] = cost_final_out[ 'high_salary'].progress_apply(lambda x: salay_convert_numarical(x))
```

```python
# Function to convert salary to annual basis based on the salary type (month, year)
def convet_month_year(salary,salary_type):
    if str(salary_type).lower() in ['year','annual']:
      return salary
    elif str(salary_type).lower() == 'month':
      return salary * 12
    else:
      return salary
```

```python
# Apply annual conversion to salary columns
cost_final_out[ 'avg_salary'] = cost_final_out.progress_apply(lambda x: convet_month_year(x['avg_salary'],x['month_year']),axis=1)
cost_final_out[ 'low_salary'] = cost_final_out.progress_apply(lambda x: convet_month_year(x['low_salary'],x['month_year']),axis=1)
cost_final_out[ 'high_salary'] = cost_final_out.progress_apply(lambda x: convet_month_year(x['high_salary'],x['month_year']),axis=1)
```

```python
# List of country names for classification purposes
countries = [
    "Afghanistan", "Albania", "Algeria", "Andorra", "Angola", "Antigua and Barbuda", "Argentina", "Armenia",
    "Australia", "Austria", "Azerbaijan", "Bahamas", "Bahrain", "Bangladesh", "Barbados", "Belarus",
    "Belgium", "Belize", "Benin", "Bhutan", "Bolivia", "Bosnia and Herzegovina", "Botswana", "Brazil",
    "Brunei", "Bulgaria", "Burkina Faso", "Burundi", "Cabo Verde", "Cambodia", "Cameroon", "Canada",
    "Central African Republic", "Chad", "Chile", "China", "Colombia", "Comoros", "Congo", "Costa Rica",
    "Croatia", "Cuba", "Cyprus", "Czech Republic", "Democratic Republic of the Congo", "Denmark", "Djibouti",
    "Dominica", "Dominican Republic", "Ecuador", "Egypt", "El Salvador", "Equatorial Guinea", "Eritrea",
    "Estonia", "Eswatini", "Ethiopia", "Fiji", "Finland", "France", "Gabon", "Gambia", "Georgia", "Germany",
    "Ghana", "Greece", "Grenada", "Guatemala", "Guinea", "Guinea-Bissau", "Guyana", "Haiti", "Honduras",
    "Hungary", "Iceland", "India", "Indonesia", "Iran", "Iraq", "Ireland", "Israel", "Italy", "Jamaica",
    "Japan", "Jordan", "Kazakhstan", "Kenya", "Kiribati", "Korea, North", "Korea, South", "Kuwait",
    "Kyrgyzstan", "Laos", "Latvia", "Lebanon", "Lesotho", "Liberia", "Libya", "Liechtenstein", "Lithuania",
    "Luxembourg", "Madagascar", "Malawi", "Malaysia", "Maldives", "Mali", "Malta", "Marshall Islands",
    "Mauritania", "Mauritius", "Mexico", "Micronesia", "Moldova", "Monaco", "Mongolia", "Montenegro",
    "Morocco", "Mozambique", "Myanmar", "Namibia", "Nauru", "Nepal", "Netherlands", "New Zealand",
    "Nicaragua", "Niger", "Nigeria", "North Macedonia", "Norway", "Oman", "Pakistan", "Palau", "Palestine",
    "Panama", "Papua New Guinea", "Paraguay", "Peru", "Philippines", "Poland", "Portugal", "Qatar",
    "Romania", "Russia", "Rwanda", "Saint Kitts and Nevis", "Saint Lucia", "Saint Vincent and the Grenadines",
    "Samoa", "San Marino", "Sao Tome and Principe", "Saudi Arabia", "Senegal", "Serbia", "Seychelles",
    "Sierra Leone", "Singapore", "Slovakia", "Slovenia", "Solomon Islands", "Somalia", "South Africa",
    "South Sudan", "Spain", "Sri Lanka", "Sudan", "Suriname", "Sweden", "Switzerland", "Syria", "Taiwan",
    "Tajikistan", "Tanzania", "Thailand", "Togo", "Tonga", "Trinidad and Tobago", "Tunisia", "Turkey",
    "Turkmenistan", "Tuvalu", "Uganda", "Ukraine", "United Arab Emirates", "United Kingdom", "United States",'USA',
    "Uruguay", "Uzbekistan", "Vanuatu", "Vatican City", "Venezuela", "Vietnam", "Yemen", "Zambia", "Zimbabwe"
]

countries = [i.lower() for i in countries]
```

```python
# Function to classify a location as 'Country' or 'Msa' based on country name presence
def checking_country(locations):
  locations = str(locations).lower()
  if locations == 'none':
    return None
  find_type = any(i for i in countries if i in locations.lower())
  if (find_type) and (',' not in locations):
    return "Counrty"
  else:
    return "Msa"
```

```python
# Apply the country checking function to classify locations
cost_final_out['locations_status'] = cost_final_out['location'].progress_apply(checking_country)
```

```python
# Group by 'locations_status' to see the count of 'Country' and 'Msa' classifications
cost_final_out.groupby(['locations_status']).size().reset_index()
```

```python
# Set Pandas display options to show all rows
pd.set_option('display.max_rows', None)
```

```python
# Display the first few MSA locations and their sources
cost_final_out[cost_final_out['locations_status']=='Msa'][['location','locations_status','source']].head()
```

```python
# Display the head of the final processed DataFrame
cost_final_out.head()
```

```python
# Merge the original input data with the final processed cost data
fin_df_cle = pd.merge(input_df,cost_final_out,on="id",how="left")
```

```python
# Display the final combined DataFrame
fin_df_cle
```

```python
# Export the final processed DataFrame to an Excel file
fin_df_cle.to_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/Cost Analysis from Secondary Sources Sample Testing Output File 18-10-2024.xlsx',index=False)
```

```python

```
```

---

# Cost Harvest Code

This notebook outlines a process for harvesting cost of talent data from various online sources using Python and the `botasaurus` library.

## Setup and Dependencies

First, we install the necessary Python packages. This includes `botasaurus` and its related libraries, as well as tools for web scraping and data manipulation.

```python
!python -m pip install bota botasaurus botasaurus-api botasaurus-requests botasaurus-driver bota botasaurus-proxy-authentication botasaurus-server --upgrade -q
```

We also need to ensure Google Chrome is installed, as some scraping tasks might rely on browser automation.

```python
# Install Google Chrome
!wget https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb
!dpkg -i google-chrome-stable_current_amd64.deb
!apt-get -f install
!sudo apt-get install xvfb
```

Next, we import all the required libraries for web scraping, asynchronous operations, and data handling.

```python
import requests
import asyncio
import aiohttp
import nest_asyncio
import pandas as pd
from bs4 import BeautifulSoup
from botasaurus.user_agent import UserAgent

from tqdm import tqdm
import re
import regex
import urllib
nest_asyncio.apply()
tqdm.pandas()



import botasaurus
from botasaurus.request import request, Request
from botasaurus.soupify import soupify
from botasaurus.browser import browser, Driver
from botasaurus.browser import browser, Driver, AsyncQueueResult

from botasaurus.browser import browser, Driver, AsyncQueueResult
from botasaurus.soupify import soupify
from tqdm import tqdm
import pandas as pd
from botasaurus.user_agent import UserAgent
from botasaurus.window_size import WindowSize
```

The following commented-out code block was for installing and using `fake-useragent`, which is an alternative to `botasaurus.user_agent`.

```python
# !pip install fake-useragent
# from fake_useragent import UserAgent
```

## Country Code Mapping

A dictionary is defined to map country names to their corresponding ISO country codes. This is useful for constructing URLs or filtering data based on country.

```python
country_codes_dict = { "Brazil": "BR", "China": "CN", "United Kingdom": "GB", "Poland": "PL", "Australia": "AU", "France": "FR", "Colombia": "CO", "Canada": "CA", "Germany": "DE", "Switzerland": "CH", "Sweden": "SE", "Netherlands": "NL", "Hungary": "HU", "Romania": "RO", "United States": "US", "Spain": "ES", "Belgium": "BE", "Italy": "IT", "India": "IN", "Paraguay": "PY", "Bangladesh": "BD", "Argentina": "AR", "Indonesia": "ID", "Türkiye": "TR", "Mexico": "MX", "Portugal": "PT", "Puerto Rico": "PR", "Slovenia": "SI", "Ecuador": "EC", "Denmark": "DK", "Czechia": "CZ", "Pakistan": "PK", "Algeria": "DZ", "Bulgaria": "BG", "Vietnam": "VN", "Japan": "JP", "New Zealand": "NZ", "Nepal": "NP", "Lithuania": "LT", "Egypt": "EG", "Austria": "AT", "Finland": "FI", "Greece": "GR", "Morocco": "MA", "Iran": "IR", "Thailand": "TH", "Peru": "PE", "Angola": "AO", "South Africa": "ZA", "Russia": "RU", "Nigeria": "NG", "Norway": "NO", "Ghana": "GH", "Chad": "TD", "Rwanda": "RW", "Guatemala": "GT", "Mali": "ML", "Singapore": "SG", "Benin": "BJ", "Dominican Republic": "DO", "South Korea": "KR", "Albania": "AL", "Croatia": "HR", "Tunisia": "TN", "Slovakia": "SK", "Jordan": "JO", "Sri Lanka": "LK", "Belarus": "BY", "Venezuela": "VE", "North Macedonia": "MK", "Guinea": "GN", "Botswana": "BW", "Ireland": "IE", "Syria": "SY", "Saudi Arabia": "SA", "Uganda": "UG", "Marshall Islands": "MH", "Chile": "CL", "Cambodia": "KH", "Democratic Republic of the Congo": "CD", "Faroe Islands": "FO", "Sierra Leone": "SL", "Iraq": "IQ", "Bosnia and Herzegovina": "BA", "Zimbabwe": "ZW", "Tanzania": "TZ", "Cayman Islands": "KY", "Cameroon": "CM", "Isle of Man": "IM", "Zambia": "ZM", "Suriname": "SR", "Åland Islands": "AX", "Nicaragua": "NI", "Gibraltar": "GI", "Madagascar": "MG", "Philippines": "PH", "Jersey": "JE", "Fiji": "FJ", "Turkmenistan": "TM", "Lesotho": "LS", "Iceland": "IS", "Laos": "LA", "Kazakhstan": "KZ", "Mozambique": "MZ", "Martinique": "MQ", "Gabon": "GA", "Costa Rica": "CR", "Honduras": "HN", "Oman": "OM", "Latvia": "LV", "Republic of the Congo": "CG", "Armenia": "AM", "Macao": "MO", "Guam": "GU", "Dominica": "DM", "Guyana": "GY", "Seychelles": "SC", "Andorra": "AD", "Serbia": "RS", "Estonia": "EE", "South Sudan": "SS", "El Salvador": "SV", "Maldives": "MV", "Kenya": "KE", "Afghanistan": "AF", "Mauritania": "MR", "Burundi": "BI", "Cyprus": "CY", "Uruguay": "UY", "Panama": "PA", "Yemen": "YE", "Burkina Faso": "BF", "Papua New Guinea": "PG", "Tajikistan": "TJ", "Moldova": "MD", "Trinidad and Tobago": "TT", "Kyrgyzstan": "KG", "Taiwan": "TW", "Ethiopia": "ET", "Comoros": "KM", "Malta": "MT", "Bhutan": "BT", "Mauritius": "MU", "Malaysia": "MY", "French Guiana": "GF", "Eswatini": "SZ", "Senegal": "SN", "Lebanon": "LB", "The Gambia": "GM", "Somalia": "SO", "Georgia": "GE", "Azerbaijan": "AZ", "Uzbekistan": "UZ", "Northern Mariana Islands": "MP", "United Arab Emirates": "AE", "Equatorial Guinea": "GQ", "New Caledonia": "NC", "Bolivia": "BO", "Mongolia": "MN", "Luxembourg": "LU", "Malawi": "MW", "Myanmar (Burma)": "MM", "Niger": "NE", "Israel": "IL", "U.S. Virgin Islands": "VI", "Ukraine": "UA", "Réunion": "RE", "Kuwait": "KW", "Jamaica": "JM", "Sudan": "SD", "Namibia": "NA", "American Samoa": "AS", "Libya": "LY", "Cabo Verde": "CV", "Bahrain": "BH", "Greenland": "GL", "Guernsey": "GG", "Guadeloupe": "GP", "San Marino": "SM", "Saint Lucia": "LC", "Liberia": "LR", "Montenegro": "ME", "Brunei": "BN", "Curaçao": "CW", "The Bahamas": "BS", "Palau": "PW", "Cuba": "CU", "Micronesia": "FM", "Haiti": "HT", "Turks and Caicos Islands": "TC", "Liechtenstein": "LI", "Aruba": "AW", "Barbados": "BB", "Togo": "TG", "Qatar": "QA", "Hong Kong": "HK", "Bermuda": "BM", "Monaco": "MC", "British Virgin Islands": "VG", "Saint Vincent and the Grenadines": "VC" }

async def country_codes_fun(country):
    country = country.strip().title()  # Normalize country name input
    if country in country_codes_dict:
        return country_codes_dict[country]
    else:
        return None
```

We can test this function to see how it works:

```python
await country_codes_fun('United kingdom')
```

## Logging Configuration

To manage potential errors and messages during the scraping process, we configure the logging system. This example sets the logging level to `CRITICAL`, meaning only critical messages will be displayed.

```python
import logging

# Set up the root logger
logger = logging.getLogger()
logger.setLevel(logging.CRITICAL)

# Create a handler that writes log messages to a file or console
handler = logging.StreamHandler()
handler.setLevel(logging.CRITICAL)  # Set level for the handler
logger.addHandler(handler)

# Example code that might generate errors
logger.error("This error will not be shown")
logger.critical("This critical message will be shown")
```

## Duplicate URL Prevention

A list is initialized to keep track of URLs that have already been processed, preventing duplicate requests.

```python
avoid_duplicata_url = []
```

## Payscale and Glassdoor Scraping

This section focuses on extracting salary data from Payscale and Glassdoor.

### Payscale Scraping

#### Payscale Data Fetching

The `@browser` decorator from `botasaurus` is used to define an asynchronous function `payscale_bato_fun` that fetches data from Payscale URLs. It handles retries, headless browsing, and user-agent randomization.

```python
payscale_bato_result = []
@browser(close_on_crash=True,max_retry=2,headless=True,reuse_driver=True,run_async=True, user_agent=UserAgent.RANDOM, window_size=WindowSize.RANDOM,wait_for_complete_page_load=True)
def payscale_bato_fun(driver: Driver, data):
    global bar
    id,url = data
    if driver.config.is_new:
        driver.google_get(url)
    response = driver.requests.get(url)
    if response.status_code in [405, 403, 429]:
        response.raise_for_status()
    if response.status_code == 202:
        raise ValueError(response.status_code)
    bar.update(1)
    payscale_bato_result.append({'response' : response.text,'id':id})
```

#### Payscale Data Harvesting

The `payscale_harvest_code` function parses the HTML content obtained from Payscale to extract specific salary-related information.

```python
async def payscale_harvest_code(response):
        source = 'payscale'
        try:
            soup = BeautifulSoup(response['response'],'lxml')
            id = response['id'] # Data collect From the Site
            title_ob = soup.find('h1',class_="rc-sub-nav__title").text.replace('Average','').split('Salary in')
            title = title_ob[0].strip()
            locations = title_ob[1].strip()
            salary_ob = soup.find('div',class_="paycharts__percentile--text")
            year_month = salary_ob.find(class_='Dropdown-placeholder').text.strip('/ ')
            salary_details = re.findall('(\w+)?(.?)(\d+)',salary_ob.text.replace(',',''))[0]

            update_ob = soup.find('div',class_="paycharts__footer").text.split('(')
            update = re.search(r'(\w+ \d+ \d+)',update_ob[1]).group(1)
            salary_count = re.findall('\d+',update_ob[0].replace(',',''))[0]

            low_salary = re.findall(r'\d+k',soup.find('div',class_="percentile-chart__low").text.replace(',',''))[0]
            high_salary = re.findall(r'\d+k',soup.find('div',class_="percentile-chart__high").text.replace(',',''))[0]

            crc_code = salary_details[0]
            symbol = salary_details[1]
            avg_salary = salary_details[2]

            return {'title':title,'location':locations,'crc_code':crc_code,'symbol':symbol,'avg_salary':avg_salary,'month_year':year_month,'low_salary':low_salary,'high_salary':high_salary,'update':update,'id':id,'salary_count':salary_count,'source':source,'res_url':res_url}
        except:
            return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'month_year':None,'low_salary':None,'high_salary':None,'update':None,'id':id,'salary_count':None,'source':source,'res_url':None}
```

We define the input data for Payscale, which includes country codes and the base URL for salary data.

```python
counrty_code = ['IN',"UK","AU",'BR','CN', 'CO', 'CR', 'CU','AE']
input_datas = [(index,f"https://www.payscale.com/research/{i}/Job=Data_Scientist/Salary") for index,i in enumerate(counrty_code)]
```

This code block executes the Payscale scraping process and collects the results.

```python
global bar
bar = tqdm(total=len(input_datas))
result = payscale_bato_fun(input_datas)
result.get()
payscale_bato_fun.close()
bar.close()
```

Finally, we print the harvested data from Payscale.

```python
for i in payscale_bato_result:
  print(await payscale_harvest_code(i))
```

### Glassdoor Scraping

#### Glassdoor Data Fetching

Similar to Payscale, this section defines a `galssdoor_bato_func` to fetch data from Glassdoor using `botasaurus`. It utilizes asynchronous queues and parallel processing for efficiency.

```python
galssdoor_bato_result = []
@browser(async_queue=True,parallel=5,close_on_crash=True,max_retry=2,headless=True,reuse_driver=True, user_agent=UserAgent.RANDOM, window_size=WindowSize.RANDOM)
def galssdoor_bato_func(driver: Driver, data):
    global bar
    id,url = data
    if driver.config.is_new:
        driver.google_get(url)
    response = driver.requests.get(url)
    if response.status_code in [403, 429]:
        response.raise_for_status()
    bar.update(1)
    galssdoor_bato_result.append({'response' : response.text,'id':id})
```

#### Glassdoor Data Harvesting

The `extractions_galssdoor` function parses the HTML content from Glassdoor to extract salary information.

```python
def extractions_galssdoor(response):
    res_text = response.get('response')
    id = response.get('id')
    soup = BeautifulSoup(res_text,'lxml')
    title_ob = soup.find(['h1', 'span'], class_=['m-0 css-zb88ad el6ke056', 'OccMedian_TitleHeading__qhuVy']).text
    title = re.split(r'\Salaries in|\Salaries',str(title_ob),flags=re.IGNORECASE)[0].strip()
    locations = re.split(r'\ in',str(title_ob))[1].strip()
    update_date = soup.find(['span','div'],class_=["css-1in2cw4 el6ke050","OccMedian_ConfidenceHeading__3zVad"]).text.split('Updated')[1].strip()
    range_ob = soup.find('div',class_=["d-flex align-items-baseline","TotalPayRange_AdditionalPayInfo__K63Qi"]).text.replace('\xa0', '')
    range_list = re.findall('(.\d+.)',range_ob)
    range_min_value = range_list[0]
    range_max_value = range_list[1]
    range_type = range_ob.split('/')[-1]
    confident_level = soup.find(['span'],class_=["d-flex","ConfidenceBadge_ConfidenceLabel___2ciT"]).text
    salaries_count = re.findall('(\d+)',soup.find(['p','div'],class_=["m-0 mt-xsm css-hzsui7 el6ke051","OccMedian_ConfidenceHeading__3zVad"]).text.replace(',',''))[0]
    text_con = soup.find(['span','p'],class_=["my-0 css-1in2cw4 el6ke050",'m-0 p-0']).text.replace(',','').replace('\xa0',' ')
    try:avarage_details = re.findall(r'is (\w+)?(.?)(\d+) \w+ (\w+) in',text_con)[0]
    except:avarage_details = None

    return [{'title':title,'locations':locations,'update_date':update_date,'range_min_value':range_min_value,'range_max_value':range_min_value,'confident_level':confident_level
            ,'range_type':range_type,'salaries_count':salaries_count,'crrcy_code':avarage_details[0],'symbol':avarage_details[1],'avg_salary':avarage_details[2],'month_year':avarage_details[3],'id':id}]
```

We prepare the input data for Glassdoor, including a larger list of country codes to increase the scope of the search.

```python
counrty_code = ['IN',"UK",'AU','BR','CN', 'CO', 'CR', 'CU','AE']*10
input_datas = [(index,f"https://www.glassdoor.co.in/Salaries/software-development-engineer-sde-salary-SRCH_KO0,33.htm") for index,i in enumerate(counrty_code)]
```

This code block executes the Glassdoor scraping process.

```python
global bar
bar = tqdm(total=len(input_datas))
# result = galssdoor_bato_func(input_datas)
# result = result.get()


scrape_place_obj: AsyncQueueResult = galssdoor_bato_func()
scrape_place_obj.put(input_datas)
results = scrape_place_obj.get()

bar.close()
galssdoor_bato_func.close()
```

Finally, we print the harvested data from Glassdoor.

```python
for i in galssdoor_bato_result:
  print(extractions_galssdoor(i))
```

This `stop` command is likely a placeholder or a debugging statement and doesn't perform any action in a Python script.

```python
stop
```

## Talent.com and Other Salary Platforms Scraping

This section details the process of harvesting salary data from various platforms like Talent.com, Salary Explorer, Salary Expert, Salary.com, Economic Research Institute, and WorldSalaries.com.

### Talent.com

#### Talent.com Data Harvesting

The `talent_page_harvest` function is designed to extract salary information from Talent.com. It constructs URLs based on job role, city, and country, handling different country codes and preventing duplicate URL requests.

```python
async def talent_page_harvest(session,input,id):
    if '//' not in input:
      role, city , country = input
      locaio_dec = city.lower().replace(' ', '+').replace(',','').strip()
      role_dec = role.lower().replace(' ', '+').replace(',','').strip()
      country_codes = await country_codes_fun(country)
      if 'US'==country_codes:
        country_codes = 'www'
        url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}&location={locaio_dec}"

      url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}"
    else:
      url = input

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        main_headers = {"authority": "www.talent.com",
                        "method": "GET",
                        "User-Agent":'Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.0.0 Safari/537.36'}
        source = 'talent'
        try:
            async with session.get(url,headers = main_headers) as response:
              # res = requests.get(url,headers = main_headers)
              soup = BeautifulSoup(await response.text(),'lxml')
              res_url = response.url
              # return soup
              # Data collect From the Site
              title_ob = soup.find('h1','c-section__header-title').text.strip(' \n')
              title = re.split(': Average| Average',title_ob,flags=re.IGNORECASE)[0].strip()

              try:locations = re.split('salary in the|salary in|salary',str(title_ob.lower().split('average')[1]))[1].strip().split(',')[0]
              except:locations = None

              salary_details = re.findall('(.?)(\d+)(\w+)',re.sub(r'[ \/\n,]', '', soup.find('div',class_="l-card__mainNumber").text))[0]

              avg_salary = salary_details[1]
              symbol = salary_details[0]
              month_year = salary_details[-1]



              try:
                  low_salary = soup.find('div',class_="l-card__stats--lowLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
                  low_salary = re.sub(r'[^\d.]', '', low_salary)
              except:low_salary = None
              try:
                  high_salary = soup.find('div',class_="l-card__stats--highLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
                  high_salary = re.sub(r'[^\d.]', '', high_salary)
              except:high_salary = None
              try:salay_count = re.findall('\d+',soup.find('div',class_="c-card__stats-based").text)[0]
              except:salay_count = None

              dict_result = {'title':title,'location':locations,'symbol':symbol,'avg_salary':avg_salary,'month_year':month_year,'low_salary':low_salary,'high_salary':high_salary,'id':id,'salary_count':salay_count,'source':source,'res_url':res_url}
              return dict_result
        except:
          return {'title':None,'location':None,'symbol':None,'avg_salary':None,'month_year':None,'low_salary':None,'high_salary':None,'id':id,'salary_count':None,'source':source,'res_url':None}

# session = aiohttp.ClientSession()
# result = await talent_page_harvest(session,'https://za.talent.com/salary?job=software+development+engineer',0)
```

The commented-out code shows an example of how to use the `talent_page_harvest` function.

```python
# result
```

### Salary Explorer

#### Salary Explorer Data Harvesting

The `salary_explorer` function extracts salary data from Salary Explorer. It parses job titles, locations, salary ranges, and other relevant details from the website.

```python
async def salary_explorer(session,url,id):
    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'salary explorer'
        async with session.get(url, headers=header) as response:
            status = response.status
            try:
                res_url = response.url
                # html = await response.text()
                soup = BeautifulSoup(html, 'lxml')
                heading = soup.find('h1').text
                job, country_year = re.split('Average Salary in|Average Salaries in',heading.strip())
                country_year_parts = country_year.strip().split()
                year = country_year_parts.pop()
                country = ' '.join(country_year_parts)

                sal_block = soup.find('div', class_="salaryblock floatedsalary shadow-light")
                sal_term = sal_block.find('div', style="font-size:.8rem;margin-bottom:2px").b.text
                sal_term = sal_term.split()[1]
                if sal_term.endswith('ly'):
                    sal_term = sal_term[:-2]
                mth_salary = sal_block.find('div', style="font-size:2.2rem").span.text
                sal_code = sal_block.find('div', style="font-size:2.2rem").find('span', style="color:#1da1f2").text
                low_sal = sal_block.find('span', class_="lowest").b.text
                high_sal = sal_block.find('span', class_="highest").b.text

                return {'title':job,'location':country,'year':year,'month_year':sal_term,'crc_code':sal_code,'avg_salary':mth_salary,'low_salary':low_sal,'high_salary':high_sal,'id':id,'source':source,'res_url':res_url}
            except:
                return {'title':None,'location':None,'year':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

# result = await salary_explorer(session,'https://www.salaryexplorer.com/average-salary-wage-comparison-sydney-software-engineer-t87j836',0)
```

The commented-out code shows an example of how to use the `salary_explorer` function.

```python
# result
```

### Salary Expert

#### Salary Expert Data Harvesting

The `salary_expert` function scrapes salary data from SalaryExpert.com. It handles different URL formats and extracts detailed salary information, including base salary, hourly rates, bonuses, and salary ranges.

```python
async def salary_expert(session,input,country, id):
        if 'http' in input:
            url = input
            city = country
        else:
            role, city, country = input
            role = role.strip().replace(' ', '-').lower()
            city_str = city.strip().replace(' ', '-').lower().replace(',','')
            url = f'https://www.salaryexpert.com/salary/job/{role}/{city_str}'

        if url not in avoid_duplicata_url:
            avoid_duplicata_url.append(url)
            usr_agnt = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
            source = 'salary expert'
            async with session.get(url, headers=usr_agnt) as response:
                res_url = response.url
                status = response.status
                try:
                    soup = BeautifulSoup(await response.text(), 'lxml')
                    link_column = soup.find('div', class_="breadcrumbs")
                    key_find = link_column.find_all('li')

                    data = [i.a['href'] if i.a else i.text.strip() for i in key_find if i.text.strip().lower() in city.lower() or city.lower() in i.text.strip().lower()]
                    if 'http' in data[0]:
                        url = data[0]
                        async with session.get(url, headers=usr_agnt) as response:
                            soup = BeautifulSoup(await response.text(), 'lxml')

                    else:
                        soup = soup

                    loc_city = link_column.find_all('li')[-1].text.strip()
                    section = soup.find('div', class_="card overview-card")
                    date_updated = link_column.find('span', string=lambda t: t and "Last Updated" in t).text
                    date_updated = date_updated.split(':')[1].strip()
                    title = section.find('div', class_="card-header").h1.text
                    divider = section.find('div', class_="base").h2.text
                    base_salary = divider.strip().replace(',','')

                    currency_code = re.search(r'\(\w+\)', base_salary).group().strip('()')
                    sal_symbol = re.match(r'^\D', base_salary).group()
                    avg_sal_amt = re.sub(r'[^\d.]', '', base_salary)
                    time_period = re.search(r'/(\w+)', base_salary).group(1)

                    hour_card = section.find('div', class_="hourly").h3#.text.strip()
                    hr_salary = hour_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                    hr_salary = re.sub(r'[^\d.]', '', hr_salary)
                    hr_time = hour_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                    bonus_card = section.find('div', class_="bonus").h3
                    bonus_salary = bonus_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                    bonus_salary = re.sub(r'[^\d.]', '', bonus_salary)
                    bonus_time = bonus_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                    range_sal = section.find('div', class_="chart-container")["data-avgjson"].strip('[]')
                    range_sal = eval(range_sal)
                    entry_sal = range_sal['Entry']
                    senior_sal = range_sal['Senior']

                    return {'title':title,'location':loc_city,'update':date_updated,'month_year':time_period,'crc_code':currency_code,'avg_salary':avg_sal_amt,'low_salary':entry_sal,'high_salary':senior_sal,'id':id,'source':source,'res_url':res_url}
                except:
                    return {'title':None,'location':None,'update':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

# result = await salary_expert(session,'https://www.salaryexpert.com/salary/job/software-developer/india','india',0)
```

The commented-out code shows an example of how to use the `salary_expert` function.

```python
# result
```

### Salary.com

#### Salary.com Data Harvesting

The `salary_com` function scrapes salary data from Salary.com. It extracts job titles, locations, average salaries, and salary ranges.

```python
async def salary_com(session,url,id):

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        sal_dict = dict()
        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'salary.com'
        id = id
        try:
            async with session.get(url, headers=header) as response:
                status = response.status
                res_url = response.url
                if status == 200:
                  soup = BeautifulSoup(await response.text(), 'lxml')
                  title = soup.find('h1').text.split('Salary in')[0].strip()
                  location = soup.h1.find('span', id="header_location").text.strip()
                  avg_sal = soup.find('div', class_="sa-salaryrange-bar-value").text.strip().replace(',','')
                  salary_detail = soup.find('div', class_="padding-left15 padding-right5").text.replace('\n','').replace(',','')

                  try: crc_code = re.findall(r'\Salary(\w+)?(.?)(\d+)', salary_detail)[0][0]
                  except: crc_code = None
                  try: symbol = re.findall(r'\Salary(\w+)?(.?)(\d+)', salary_detail)[0][1]
                  except: symbol = None

                  avg_salary = re.findall(r'(\d+)', avg_sal)[0]
                  low_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-min").text.strip())
                  high_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-max").text.strip())

                  month_year = 'year'

                  return {'title':title,'location':location,'crc_code':crc_code,'symbol':symbol,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url,'month_year':month_year}
                else:
                  return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':res_url,'month_year':None}
        except:
            return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None,'month_year':None}


# result = await salary_com(session,'https://www.salary.com/research/in-salary/benchmark/software-engineer-i-salary/in',0)
```

The commented-out code shows an example of how to use the `salary_com` function.

```python
# result
```

### Economic Research Institute

#### Economic Research Institute Data Harvesting

The `erieri` function scrapes salary data from Economic Research Institute (ERI). It constructs URLs based on job role, country, and city, and extracts comprehensive salary details.

```python
async def erieri(session,input, country,id):
        sal_dict = dict()
        city_map_check = False
        if '//' in input:
            url = input
            city = country
        else:
            city_map_check = True
            role, city = input
            role = role.replace(' ', '-').lower()
            if city == country:
                city_str = ''
            else:
                city_str = city.replace(' ', '-').lower().split(',')[0].strip()
            country = country.strip().replace(' ', '-').lower()

            url = f'https://www.erieri.com/salary/job/{role}/{country}/{city_str}'

        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'erieri'

        if url not in avoid_duplicata_url:
            avoid_duplicata_url.append(url)
            async with session.get(url, headers=header) as response:
                status = response.status
                res_url = response.url
                sal_dict['id'] = id
                sal_dict['status'] = status
                try:
                    soup = BeautifulSoup(await response.text(), 'lxml')
                    if city_map_check:
                        section = soup.find('div', class_="row non-mobile")
                        path_section = section.find('div', class_="col-md-12")
                        key_find = section.find_all('li')
                        data = [i.a['href'] if i.a else i.text.strip(' \n>') for i in key_find if i.text.strip(' \n>').lower() in city.lower() or city.lower() in i.text.strip(' \n>').lower()]
                        if data:
                            if 'http' in data[0]:
                                url = data[0]
                                async with session.get(url, headers=header) as response:
                                    soup = BeautifulSoup(await response.text(), 'lxml')

                            else:
                                soup = soup
                        else:
                            soup = soup
                    section = soup.find('div', class_="row non-mobile")
                    h1_tag = soup.find('h1')
                    title = h1_tag.find('span', class_="job-title").get_text(strip=True)
                    if title.endswith('Salary'):
                        title = title.replace('Salary', '').strip()
                    [h.extract() for h in h1_tag.find_all('span')]
                    locate = h1_tag.get_text(strip=True).lstrip('in ')
                    # locate = soup.h1.find('div', class_="job-location").text.strip()
                    sal_panel = soup.find('div', class_="average-pay-panel")
                    sal_part = sal_panel.find('div', class_="aln-ctr annual-salary-label")
                    avg_sal_part = sal_part.h2.text.strip()
                    crc_code = ''.join(re.findall(r'[A-Z]+', avg_sal_part))
                    symbol = ''.join(regex.findall(r'\p{Sc}', avg_sal_part))

                    salary_details_desc = soup.find('div', class_="aln-lt").text.replace('\n', '').replace(',', '').strip()

                    month_year = re.findall(f'\w+\d+ a (\w+)',salary_details_desc,re.IGNORECASE)[0]

                    avg_salary = re.sub(r'[^\d.]', '', avg_sal_part)
                    update = section.find('div', class_="col-md-4").text.split(':')[1].strip()
                    sal_recap = soup.find('div', id="salaryRecapPanel").p.text
                    content = re.findall(r'is between\s*(.*?)\s*\.', sal_recap, re.DOTALL)
                    cleaned_text_list = [re.sub(r'[^\w.]', '', text) for text in content]
                    low_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[0])
                    high_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[1])
                    return {'title':title,'location':locate,'crc_code':crc_code,'symbol':symbol,'month_year':month_year,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'update':update,'source':source,'res_url':res_url}
                except:
                    return {'title':None,'location':None,'crc_code':None,'symbol':None,'month_year':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'update':None,'source':source,'res_url':None}


# session = aiohttp.ClientSession()
# result = await erieri(session,'https://www.erieri.com/salary/job/it-software-engineer/malaysia','Australia',1)
```

The commented-out code shows an example of how to use the `erieri` function.

```python
# result
```

### WorldSalaries.com

#### WorldSalaries.com Data Harvesting

The `world_salaries` function extracts salary data from WorldSalaries.com. It parses job titles, years, salary figures, and currency codes.

```python
async def world_salaries(session,input,id):
    if 'http' in input:
        url = input
    else:
      role, city , country = input
      role = role.strip().replace(' ', '-').lower()
      country = country.replace(' ', '-').lower()
      url = f'https://worldsalaries.com/average-{role}-salary-in-{country}/'
    source = 'worldsalaries'
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        async with session.get(url, headers=header) as response:
            status = response.status
            res_url = response.url
            sal_dict = dict()
            sal_dict['id'] = id
            sal_dict['status']= status
            if status == 200:
                soup = BeautifulSoup(await response.text(), 'lxml')
                section = soup.find('div', class_="salary-summary box px-5").find_all('div', class_="columns mb-0")
                h1_find = soup.find('h1').text.strip()
                title = h1_find.split('Salary in')[0].strip()
                year = re.search(r'\b\d{4}\b', h1_find).group()
                avg_salary = section[0].find_all('span')[1].text.strip().replace(',','').split()[0]
                low_salary = section[1].find_all('span')[1].text.strip().replace(',','').split()[0]
                high_salary = section[2].find_all('span')[1].text.strip().replace(',','').split()[0]
                crc_code = section[2].find_all('span')[1].text.strip().replace(',','').split()[1]

                month_year = 'year'

                return {'title':title,'year':year,'crc_code':crc_code,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url,'month_year':month_year}
            else:
                return {'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None,'month_year':None}

# session = aiohttp.ClientSession()
# result1 = await world_salaries(session,'https://worldsalaries.com/average-data-quality-analyst-salary-in-united-states/',0)
```

The commented-out code shows an example of how to use the `world_salaries` function.

```python
# result1
```

## Bing Search Integration

This section explains how to use Bing search to find relevant salary data when direct scraping fails or to augment existing data.

### Bing Search Setup

We define headers for the Bing search requests and create functions to process search results.

```python
from types import NoneType
headers = {'user-agent':'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36'}

async def operation_harvest_code(soup, id):
    try:
        datas = []
        source = None
        for i in soup.find("ol", id="b_results").find_all("li"):
            try:
                title = i.find("h2").find("a").text
                titel_url = i.find("a", class_="tilk").get("href")
            except:
                title = titel_url = None
            try:
                source = i.find("div", class_="tptt").text
            except:
                source = None
            try:
                desc = i.find("div", class_="b_caption").text.strip()
            except:
                desc = None

            if title != None:
                datas.append((title, titel_url, desc, source, id))

    except:
        datas = [(None, None, None, None, id)]
    return datas

collect_bing_search_url = []
async def bing_search_func(id , role, location, country ,source , conditions):

    query_text = f"'{role} in {location},{country}' {' OR '.join(f'site:{i}.com' for i in source)}"
    # return query_text
    query = urllib.parse.quote(query_text)
    url = f"https://www.bing.com/search?q={query}"

    collect_bing_search_url.append(url)

    res = requests.get(url,headers = headers)
    soup = BeautifulSoup(res.text, 'html.parser')

    return await operation_harvest_code(soup,id)

async def validate_page(role_data):

    conditions = role_data['keyword']
    rolse_names = role_data['job_role']

    conditions_check = f"""{conditions}"""
    contions_case = conditions_check.replace("OR",",").replace("AND",",").replace("NOT",",")
    rolse_names = eval(contions_case)
    id , role, location, country ,source , conditions = role_data['id'] , role_data['job_role'] , role_data['location'] , role_data['country'] , role_data['source'] , role_data['keyword']
    split_source =[source[i:i + 1] for i in range(0, len(source), 1)]

    result_list = []
    for i in split_source:
        results = await bing_search_func(id , role, location, country ,i , conditions)
        result_list.extend(results)

    listofroles = []
    for i in rolse_names[0][0]:
      for j in rolse_names[0][1]:
        listofroles.append(f"{i.strip()} {j.strip()}")


    source = ['payscale','salary','salaryexplorer','erieri','worldsalaries','salary.com','talent']

    matches_result = []
    for role in listofroles:
      for result in result_list:
        if role.lower() in str(result[0]).lower(): # Match Case
          if any(role_key.lower() in role.lower() for role_key in rolse_names[-1])==False: # Not Match Case
            if any(domain in result[1].lower().replace(' ','') for domain in source):
              matches_result.append(result+(role,))

    return [(*matc, country.strip()) for matc in matches_result]
```

## Compile and Process Data

This section outlines the steps for compiling and processing the harvested data, including data loading, cleaning, and integration with Bing search results.

```python
# Searchable functions
# 1. talent_page_harvest , salary_expert , erieri , world_salaries
#Un Searchable functions
# 2. payscale_harvest_code , salary_explorer , salary_com
```

We load the input data from an Excel file.

```python
input_df = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/Software Development Engineer (1).xlsx')
input_df['id'] = input_df.index
```

The `input_df` is displayed.

```python
input_df
```

The following commented-out code shows how to shuffle the DataFrame.

```python
# input_df = input_df.sample(frac=1).reset_index(drop=True)
```

We filter the input data to include only records for 'Bengaluru'.

```python
input_df = input_df[input_df['Location'].str.lower().str.contains('bengaluru')]
```

A copy of the filtered DataFrame is created for further processing.

```python
test_input_df = input_df[0:]
```

A helper function `remove_words` is defined to clean up location strings.

```python
def remove_words(text):
    words_to_remove = ['greater', 'area']
    pattern = r'\b(?:' + '|'.join(re.escape(word) for word in words_to_remove) + r')\b'
    text = re.sub(pattern, '', text, flags=re.IGNORECASE)
    # Remove any extra spaces left after removing words
    text = re.sub(r'\s+', ' ', text).strip()
    return text
```

The `remove_words` function is applied to the 'Location' column.

```python
test_input_df['Location'] = test_input_df['Location'].progress_apply(lambda x: remove_words(x))
```

The 'Location' column is further processed to extract the first part of the location string.

```python
test_input_df['Location'] = test_input_df['Location'].apply(lambda x: x.split(',')[0].strip())
```

A DataFrame for Bing search is prepared by copying the test data and assigning sources.

```python
test_input_df_bing = test_input_df.copy()
test_input_df_bing['source'] = [['payscale','salary','salaryexplorer']] * len(test_input_df_bing)
test_input_df_bing = test_input_df_bing.explode('source')
```

The head of the `test_input_df_bing` DataFrame is displayed.

```python
test_input_df_bing.head()
```

Input details are extracted from the DataFrame.

```python
input_details_list = test_input_df[['id','Job Role' ,	'Location',	'Country']].values.tolist()
```

The first element of `input_details_list` is printed.

```python
input_details_list[0]
```

This code block orchestrates the data harvesting from various sources and Bing search. It initializes an empty list `avoid_duplicata_url` and then proceeds to gather results from different functions.

```python
avoid_duplicata_url = []

async def gather_results(data_list):
  async with aiohttp.ClientSession() as session:
    tasks = []
    for inp_ob in input_details_list:
      # tasks.append(payscale_harvest_code(session, data[0], data[1]))
      role_data = tuple(i.strip() for i in (inp_ob[1],inp_ob[2],inp_ob[3]))
      tasks.append(talent_page_harvest(session, role_data, inp_ob[0]))
      tasks.append(salary_expert(session, role_data,inp_ob[3],inp_ob[0]))
      # tasks.append(salary_com(session, data[0], data[1],data[2]))
      tasks.append(erieri(session, role_data[:-1],inp_ob[3],inp_ob[0]))
      # tasks.append(salary_explorer(session, data[0], data[1],data[2]))
      tasks.append(world_salaries(session, role_data, inp_ob[0]))
      # Append the coroutine itself, not the result of calling it
    results = [await task for task in tqdm(tasks)]  # Await each coroutine in the list
  return results
result = await gather_results(input_details_list)
```

The results are normalized into a pandas DataFrame.

```python
get_from_source = pd.json_normalize(result)
```

The columns of the `get_from_source` DataFrame are displayed.

```python
get_from_source.columns
```

This section filters the data to find entries where 'avg_salary' is not missing, marks them as 'from_source', and then identifies entries where 'avg_salary' is missing.

```python
#from source found
from_soufound = get_from_source[get_from_source['avg_salary'].notna()]
from_soufound['type'] = 'from_source'
```

Entries with missing 'avg_salary' are merged with the `test_input_df_bing` DataFrame to prepare them for Bing search.

```python
# not_get_souserch =
from_sounot = get_from_source[get_from_source['avg_salary'].isna()][['id', 'source']]
from_sounot_df = pd.merge(from_sounot,test_input_df,on='id',how='left')
```

The head of `from_sounot_df` is displayed.

```python
from_sounot_df.head()
```

The `from_sounot_df` and `test_input_df_bing` DataFrames are concatenated and sorted by 'id'.

```python
ready_to_bing_df = pd.concat([from_sounot_df,test_input_df_bing]).sort_values('id')
```

The head of `ready_to_bing_df` is displayed.

```python
ready_to_bing_df.head()
```

The `ready_to_bing_df` is grouped by 'id' to create a list of query parts for Bing search.

```python
query_part = ready_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':[i for i in x['source'].to_list() if i is not None],'keyword':x['Keyword'].values[0],'id':x['id'].values[0]}).to_list()
```

The first element of `query_part` is printed.

```python
query_part[0]
```

This asynchronous function `bing_url_clean` takes a URL and cleans it by removing any fragment identifier (text after '#').

The `bing_validations_func` orchestrates the Bing search process. It iterates through `query_part`, calls `validate_page` for each query, and then processes the Bing results by cleaning URLs and fetching detailed data from various sources.

```python
async def bing_url_clean(url):
  try:mke_url = url.split('#')[0].strip()
  except:mke_url = url
  return mke_url

async def bing_validations_func(query_part):
  collect_result_bing_m = []
  for quer_bing in tqdm(query_part):
    result = await validate_page(quer_bing)
    collect_result_bing_m.extend(result)



  # validations bing result avoiding duplicate roles
  test_set = []
  collect_result_bing = []

  # for i in collect_result_bing_m:
  #   data = ''.join(str(i) for i in (i[-4:])).lower().strip().replace(' ','')
  #   # if data not in test_set:
  #   if any(loc.lower().strip() in ' '.join(str(x) for x in i[:3] if x is not None).lower().strip() for loc in i[-1].split(',')):
  #       test_set.append(data)
  #       collect_result_bing.append(i)

  collect_url = [(await bing_url_clean(i[1]),i[-3],i[-1]) for i in collect_result_bing_m]

  payscale_task = []
  task = []
  session = aiohttp.ClientSession()
  for i in collect_url:
    url = i[0]
    id = i[1]
    country = i[2]

    if 'payscale' in str(url):
      payscale_task.append(url)
    elif 'salaryexpert' in str(url):
      task.append(salary_expert(session, url,country, id))
    elif 'erieri' in str(url):
      task.append(erieri(session, url,country, id))
    elif 'worldsalaries' in str(url):
      task.append(world_salaries(session, url, id))
    elif ('salary' in str(url)) and ('salaryexplorer' not in str(url)):
      task.append(salary_com(session, url, id))
    elif 'talent' in str(url):
      task.append(talent_page_harvest(session, url, id))
    elif 'salaryexplorer' in str(url):
      task.append(salary_explorer(session, url,id))
    else:
      pass

  final_bing_get_source = []
  for i in tqdm(task):
    final_bing_get_source.append(await i)


  return collect_result_bing_m,collect_url,final_bing_get_source
```

The Bing search validation process is executed.

```python
collect_result_bing,collect_url,final_bing_get_source = await bing_validations_func(query_part)
```

The Bing search results are displayed.

```python
collect_result_bing
```

The number of collected URLs is shown.

```python
len(collect_url)
```

The Bing search results are normalized into a DataFrame, and a 'type' column is added to identify them as 'bing_search'.

```python
b_sea_sour_out = pd.json_normalize(final_bing_get_source)

b_sea_sour_out['collect_url'] = [i[0] for i in collect_url]
b_sea_sour_out['type'] = 'bing_search'
```

The data from direct sources and Bing search results are concatenated.

```python
final_out_df = pd.concat([from_soufound,b_sea_sour_out])
```

This line displays the count of records grouped by 'id' and 'source' for entries where 'avg_salary' is not null.

```python
final_out_df[final_out_df['avg_salary'].notna()].groupby(['id','source']).size().reset_index().sort_values('id').head()
```

The values of the 'collect_url' column for the first entry are accessed.

```python
final_out_df['collect_url'][0].values
```

The first row of `final_out_df` where 'avg_salary' is NaN is displayed.

```python
final_out_df[final_out_df['avg_salary'].isna()].values[0]
```

The total number of results from the `result` list is printed.

```python
len(result)
```

This code calculates and displays the number of entries in `final_out_df` where both 'symbol' and 'crc_code' are NaN, and extracts their 'collect_url' values.

```python
len(final_out_df[final_out_df['symbol'].isna() & final_out_df['crc_code'].isna()]['collect_url'].values)
```

This checks if a specific URL is present in the `avoid_duplicata_url` list.

```python
"https://www.erieri.com/salary/job/it-software-engineer/malaysia" in avoid_duplicata_url
```

The `final_out_df` is filtered to include only rows where 'avg_salary' is not null.

```python
final_out_mdf = final_out_df[final_out_df['avg_salary'].notna()]
```

This merges the filtered data (`final_out_mdf`) with the `test_input_df` based on 'id', and adds a 'locations_type' column with the value 'Msa'.

```python
msa_final_mdf = pd.merge(test_input_df,final_out_mdf,on='id',how='left')
msa_final_mdf['locations_type'] = 'Msa'
```

The value counts for the 'type' column in `msa_final_mdf` are displayed.

```python
msa_final_mdf['type'].value_counts()
```

This displays rows from `msa_final_mdf` where both 'symbol' and 'crc_code' are NaN.

```python
msa_final_mdf[msa_final_mdf['symbol'].isna() & msa_final_mdf['crc_code'].isna()]
```

This displays the count of records grouped by 'id' and 'source', sorted by 'id', for the `msa_final_mdf` DataFrame.

```python
msa_final_mdf.groupby(['id','source']).size().reset_index().sort_values('id').head()
```

The columns of the `msa_final_mdf` DataFrame are displayed.

```python
msa_final_mdf.columns
```

The head of the `msa_final_mdf` DataFrame is displayed.

```python
msa_final_mdf.head()
```

## Country Harvest

This section focuses on harvesting country-level salary data, using Bing search to find relevant information.

```python
country_to_bing = test_input_df.drop_duplicates(['Job Role','Country'])
country_to_bing['id'] = range(len(country_to_bing))
```

The 'source' column is added and then exploded to create separate rows for each source. The original 'source' column is then dropped.

```python
country_to_bing['source'] =  [['payscale','salary','salaryexplorer','erieri','worldsalaries','salary.com','talent']] * len(country_to_bing)
country_to_bing_df = country_to_bing.explode('source')
country_to_bing.drop('source',axis=1,inplace=True)
```

The data is grouped by 'id' to create query parts for Bing search, similar to the previous section.

```python
country_bing_query = query_part = country_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':[i for i in x['source'].to_list() if i is not None],'keyword':x['Keyword'].values[0],'id':x['id'].values[0]}).to_list()
```

The first query part for country-level Bing search is printed.

```python
country_bing_query[0]
```

The `bing_validations_func` is called to perform the country-level Bing searches and data harvesting.

```python
C_collect_result_bing,C_collect_url,C_final_bing_get_source = await bing_validations_func(country_bing_query)
```

The Bing search results for the country harvest are displayed.

```python
C_collect_result_bing
```

This conditional statement checks if the 'title' key is missing in the `C_final_bing_get_source` list and, if so, pads it with dictionaries containing None values to ensure consistent structure.

```python
if 'title' not in C_final_bing_get_source:
  C_final_bing_get_source = [{'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':None,'source':None,'res_url':None,'month_year':None}]*len(C_final_bing_get_source)
```

The Bing search results for the country harvest are normalized into a DataFrame, and columns for 'collect_url' and 'locations_type' are added. Rows with missing 'avg_salary' are filtered out.

```python
country_out_df = pd.json_normalize(C_final_bing_get_source)
country_out_df['collect_url'] = [i[0] for i in C_collect_url]
country_out_df['type'] = 'bing_search'
country_out_df['locations_type'] = 'Country'

country_out_df = country_out_df[country_out_df['avg_salary'].notna()]
```

The `country_out_df` is displayed.

```python
country_out_df
```

This filters `country_out_df` to keep only rows where 'avg_salary' is NaN.

```python
country_out_df = country_out_df[country_out_df['avg_salary'].isna()]
```

The `country_to_bing` DataFrame is merged with the filtered `country_out_df` based on 'id'.

```python
country_cost_mdf = pd.merge(country_to_bing,country_out_df,on="id",how="left")
```

This filters `country_cost_mdf` to retain only rows where 'avg_salary' is not NaN.

```python
country_cost_mdf = country_cost_mdf[country_cost_mdf['avg_salary'].notna()]
```

The `msa_final_mdf` (data for MSA locations) and `country_cost_mdf` (data for country level) DataFrames are concatenated into `cost_final_out`.

```python
cost_final_out = pd.concat([msa_final_mdf,country_cost_mdf])
```

This displays the `cost_final_out` DataFrame, filtered to show only entries where 'avg_salary' is not null.

```python
cost_final_out[cost_final_out['avg_salary'].notna()]
```

This merges the `cost_final_out` DataFrame with the original `input_df` based on 'S.No.' to add location information back. It then filters for rows where 'avg_salary' is not null.

```python
fin_df_cle = pd.merge(cost_final_out,input_df[['S.No.','Location']],on="S.No.",how="left")
```

The columns of `fin_df_cle` are displayed.

```python
fin_df_cle.columns
```

This filters `fin_df_cle` to keep only rows where 'avg_salary' is not null.

```python
fin_df_cle = fin_df_cle[fin_df_cle['avg_salary'].notna()]
```

The final cleaned DataFrame `fin_df_cle` is displayed.

```python
fin_df_cle
```

The following commented-out code shows how to save the final DataFrame to an Excel file.

```python
# fin_df_cle.to_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/.xlsx',index=False)
```

---

# Cost Harvest Code

This notebook outlines a Python script designed to harvest salary data from various online sources. It utilizes asynchronous programming for efficient web scraping and `BeautifulSoup` for parsing HTML content.

## Setup and Imports

This section imports necessary libraries for web scraping, asynchronous operations, and data manipulation.

```python
import requests
import asyncio
import aiohttp
import nest_asyncio
import pandas as pd
from bs4 import BeautifulSoup
from tqdm import tqdm
import re
nest_asyncio.apply()
import urllib
```

## Google Drive Mount

This cell is for mounting Google Drive, which might be used to store or retrieve data.

```python
from google.colab import drive
drive.mount('/content/drive')
```

## Country Code Mapping

This section defines a dictionary to map country codes to their full names and then converts it into a list of dictionaries for easier lookup.

```python
country_codes = { 'AF': 'Afghanistan', 'AL': 'Albania', 'DZ': 'Algeria', 'AS': 'American Samoa', 'AD': 'Andorra', 'AO': 'Angola', 'AI': 'Anguilla', 'AQ': 'Antarctica', 'AG': 'Antigua and Barbuda', 'AR': 'Argentina', 'AM': 'Armenia', 'AW': 'Aruba', 'AU': 'Australia', 'AT': 'Austria', 'AZ': 'Azerbaijan', 'BS': 'Bahamas', 'BH': 'Bahrain', 'BD': 'Bangladesh', 'BB': 'Barbados', 'BY': 'Belarus', 'BE': 'Belgium', 'BZ': 'Belize', 'BJ': 'Benin', 'BM': 'Bermuda', 'BT': 'Bhutan', 'BO': 'Bolivia', 'BA': 'Bosnia and Herzegovina', 'BW': 'Botswana', 'BV': 'Bouvet Island', 'BR': 'Brazil', 'IO': 'British Indian Ocean Territory', 'BN': 'Brunei Darussalam', 'BG': 'Bulgaria', 'BF': 'Burkina Faso', 'BI': 'Burundi', 'KH': 'Cambodia', 'CM': 'Cameroon', 'CA': 'Canada', 'CV': 'Cape Verde', 'KY': 'Cayman Islands', 'CF': 'Central African Republic', 'TD': 'Chad', 'CL': 'Chile', 'CN': 'China', 'CX': 'Christmas Island', 'CC': 'Cocos (Keeling) Islands', 'CO': 'Colombia', 'KM': 'Comoros', 'CG': 'Congo', 'CD': 'Congo, Democratic Republic of the', 'CK': 'Cook Islands', 'CR': 'Costa Rica', 'HR': 'Croatia', 'CU': 'Cuba', 'CW': 'Curaçao', 'CY': 'Cyprus', 'CZ': 'Czech Republic', 'DK': 'Denmark', 'DJ': 'Djibouti', 'DM': 'Dominica', 'DO': 'Dominican Republic', 'EC': 'Ecuador', 'EG': 'Egypt', 'SV': 'El Salvador', 'GQ': 'Equatorial Guinea', 'ER': 'Eritrea', 'ET': 'Ethiopia', 'FK': 'Falkland Islands', 'FO': 'Faroe Islands', 'FJ': 'Fiji', 'FI': 'Finland', 'FR': 'France', 'GF': 'French Guiana', 'PF': 'French Polynesia', 'TF': 'French Southern Territories', 'GA': 'Gabon', 'GM': 'Gambia', 'GE': 'Georgia', 'DE': 'Germany', 'GH': 'Ghana', 'GI': 'Gibraltar', 'GR': 'Greece', 'GL': 'Greenland', 'GD': 'Grenada', 'GP': 'Guadeloupe', 'GU': 'Guam', 'GT': 'Guatemala', 'GG': 'Guernsey', 'GN': 'Guinea', 'GW': 'Guinea-Bissau', 'GY': 'Guyana', 'HT': 'Haiti', 'HM': 'Heard Island and McDonald Islands', 'VA': 'Holy See', 'HN': 'Honduras', 'HK': 'Hong Kong', 'HU': 'Hungary', 'IS': 'Iceland', 'IN': 'India', 'ID': 'Indonesia', 'IR': 'Iran', 'IQ': 'Iraq', 'IE': 'Ireland', 'IM': 'Isle of Man', 'IL': 'Israel', 'IT': 'Italy', 'JE': 'Jersey', 'JO': 'Jordan', 'JP': 'Japan', 'KZ': 'Kazakhstan', 'KE': 'Kenya', 'KI': 'Kiribati', 'KP': 'Korea, Democratic People\'s Republic of', 'KR': 'Korea, Republic of', 'KW': 'Kuwait', 'KG': 'Kyrgyzstan', 'LA': 'Lao People\'s Democratic Republic', 'LV': 'Latvia', 'LB': 'Lebanon', 'LS': 'Lesotho', 'LR': 'Liberia', 'LY': 'Libya', 'LI': 'Liechtenstein', 'LT': 'Lithuania', 'LU': 'Luxembourg', 'MO': 'Macao', 'MK': 'North Macedonia', 'MG': 'Madagascar', 'MW': 'Malawi', 'MY': 'Malaysia', 'MV': 'Maldives', 'ML': 'Mali', 'MT': 'Malta', 'MH': 'Marshall Islands', 'MQ': 'Martinique', 'MR': 'Mauritania', 'MU': 'Mauritius', 'YT': 'Mayotte', 'MX': 'Mexico', 'FM': 'Micronesia (Federated States of)', 'MD': 'Moldova', 'MC': 'Monaco', 'MN': 'Mongolia', 'ME': 'Montenegro', 'MS': 'Montserrat', 'MA': 'Morocco', 'MZ': 'Mozambique', 'MM': 'Myanmar', 'NA': 'Namibia', 'NR': 'Nauru', 'NP': 'Nepal', 'NL': 'Netherlands', 'NC': 'New Caledonia', 'NZ': 'New Zealand', 'NI': 'Nicaragua', 'NE': 'Niger', 'NG': 'Nigeria', 'NU': 'Niue', 'NF': 'Norfolk Island', 'MP': 'Northern Mariana Islands', 'NO': 'Norway', 'OM': 'Oman', 'PK': 'Pakistan', 'PW': 'Palau', 'PS': 'Palestine, State of', 'PA': 'Panama', 'PG': 'Papua New Guinea', 'PY': 'Paraguay', 'PE': 'Peru', 'PH': 'Philippines', 'PN': 'Pitcairn', 'PL': 'Poland', 'PT': 'Portugal', 'PR': 'Puerto Rico', 'QA': 'Qatar', 'RE': 'Réunion', 'RO': 'Romania', 'RU': 'Russian Federation', 'RW': 'Rwanda', 'SH': 'Saint Helena, Ascension and Tristan da Cunha', 'KN': 'Saint Kitts and Nevis', 'LC': 'Saint Lucia', 'PM': 'Saint Pierre and Miquelon', 'VC': 'Saint Vincent and the Grenadines', 'WS': 'Samoa', 'SM': 'San Marino', 'ST': 'Sao Tome and Principe', 'SA': 'Saudi Arabia', 'SN': 'Senegal', 'RS': 'Serbia', 'SC': 'Seychelles', 'SL': 'Sierra Leone', 'SG': 'Singapore', 'SX': 'Sint Maarten', 'SK': 'Slovakia', 'SI': 'Slovenia', 'SB': 'Solomon Islands', 'SO': 'Somalia', 'ZA': 'South Africa', 'GS': 'South Georgia and the South Sandwich Islands', 'SS': 'South Sudan', 'ES': 'Spain', 'LK': 'Sri Lanka', 'SD': 'Sudan', 'SR': 'Suriname', 'SJ': 'Svalbard and Jan Mayen', 'SZ': 'Eswatini', 'SE': 'Sweden', 'CH': 'Switzerland', 'SY': 'Syrian Arab Republic', 'TW': 'Taiwan', 'TJ': 'Tajikistan', 'TZ': 'Tanzania, United Republic of', 'TH': 'Thailand', 'TL': 'Timor-Leste', 'TG': 'Togo', 'TK': 'Tokelau', 'TO': 'Tonga', 'TT': 'Trinidad and Tobago', 'TN': 'Tunisia', 'TR': 'Turkey', 'TM': 'Turkmenistan', 'TC': 'Turks and Caicos Islands', 'TV': 'Tuvalu', 'UG': 'Uganda', 'UA': 'Ukraine', 'AE': 'United Arab Emirates', 'GB': 'United Kingdom of Great Britain and Northern Ireland', 'US': 'United States of America',"US":'United States', 'UM': 'United States Minor Outlying Islands', 'UY': 'Uruguay', 'UZ': 'Uzbekistan', 'VU': 'Vanuatu', 'VE': 'Venezuela', 'VN': 'Viet Nam', 'VG': 'Virgin Islands, British', 'VI': 'Virgin Islands, U.S.', 'WF': 'Wallis and Futuna', 'EH': 'Western Sahara', 'YE': 'Yemen', 'ZM': 'Zambia', 'ZW': 'Zimbabwe' }
country_codes_list = []
for i in country_codes.keys():
  country_codes_list.append({country_codes[i]:i})
```

### Country Code Lookup Function

This asynchronous function takes a country name as input and returns its corresponding country code from the `country_codes_list`.

```python
async def country_codes_fun(country):
  country_codes = next(iter([i for i in country_codes_list if country.lower().strip().replace(' ','')==next(iter(i.keys())).lower().replace(' ','')][0].values()))
  return country_codes
```

### Example Usage of Country Code Function

This demonstrates how to use the `country_codes_fun` to get the code for 'India'.

```python
await country_codes_fun('india')
```

---

## Payscale Data Harvesting

This section defines a function to scrape salary data from Payscale.com. It includes detailed `headers` and `cookies` to mimic a browser request.

```python
headers = {
    "authority": "www.payscale.com",
    "method": "GET",
    "path": "/research/AU/Job=Software_Engineer/Salary/5fbb67be/Perth",
    "scheme": "https",
    "accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7",
    "accept-encoding": "gzip, deflate, br, zstd",
    "accept-language": "en-US,en;q=0.9,ta;q=0.8",
    "cache-control": "max-age=0",
    "priority": "u=0, i",
    "sec-ch-ua": "\"Not)A;Brand\";v=\"99\", \"Google Chrome\";v=\"127\", \"Chromium\";v=\"127\"",
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": "\"Windows\"",
    "sec-fetch-dest": "document",
    "sec-fetch-mode": "navigate",
    "sec-fetch-site": "none",
    "sec-fetch-user": "?1",
    "upgrade-insecure-requests": "1",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36"
}

cookies = {
    "client-origin": "non-eu",
    "optimizelyEndUserId": "oeu1722502972713r0.6141251438873561",
    "cookieVersion": "3",
    "isLoggedIn": "false",
    "hasReport": "false",
    "_gcl_au": "1.1.1856313824.1722502975",
    "_gid": "GA1.2.1334725871.1722502976",
    "_biz_uid": "01ef8b8dd0ce4a3ed92d9762a54e6cd3",
    "ai_user": "xUw6F|2024-08-01T09:02:56.005Z",
    "_mkto_trk": "id:233-EVV-192&token:_mch-payscale.com-1722502976072-57344",
    "_clck": "1fek4ji%7C2%7Cfny%7C0%7C1674",
    "_gd_visitor": "dcc2eb8d-986e-4aaa-87d7-c9597d4d4d96",
    "_gd_session": "6fa57b1a-02de-4e25-8a0f-5a563d532bb9",
    "_biz_flagsA": "%7B%22Version%22%3A1%2C%22ViewThrough%22%3A%221%22%2C%22XDomain%22%3A%221%22%2C%22Mkto%22%3A%221%22%7D",
    "_zitok": "2cab0846e30eff4728601722502977",
    "cb_user_id": "null",
    "cb_group_id": "null",
    "cb_anonymous_id": "%229c6427be-af4a-4a5f-98dc-36db1d184876%22",
    "_an_uid": "0",
    "vs_vid": "OXAk6gjQwsXzp",
    "vs_vfs": "1",
    "vs_sid": "nXD5jMkx2sgD",
    "drift_campaign_refresh": "fe093837-2a28-4cb5-98d2-807527eaf9e1",
    "drift_aid": "b3803245-6e0f-416e-bcaa-b48d175f989e",
    "driftt_aid": "b3803245-6e0f-416e-bcaa-b48d175f989e",
    "__gads": "ID",
    "__gpi": "UID",
    "__eoi": "ID",
    "jarLong": "l1%2bZWGQIxEzHWw6z4V9aPw%3d%3d%3bbGFzdHNlc3Npb25pZD0%3d%3bZW1haWw9%3bdj1BRkJCMEMxRDgwMEU0NEU1QjBBNjE1NTA5NTZEMTBBRg%3d%3d",
    "clear-cookies": "true",
    "__AntiXsrfToken": "a81df168425c48b998f273bc9f12ccf6",
    "_fbp": "fb.1.1722505384224.5899875111088400",
    "IR_gbd": "payscale.com",
    "vs_intent": "Mid",
    "aws-waf-token": "07535e17-6a1a-43bb-815a-3eda39ba877f:BgoAaf1DNxVAAQAA:7fPtRTJBJFGZWN5C31ETPgsYBPjb2uRzQc6VRr+X9p1xnMSOtuaDlORQizwJFeHu7v1bxW3NlC2JFAMj2kT92NaaSk5qai3WRj89dpBdOQN4xMrkYDng1jtfBMC+hnp2QKQRmAnmWqOaIqPcqOtlPCvS/EGCsExuuG7kcZLDkZMFl3W8cYo9gqoA3Qiv20EZh7FLjFkvHLspZb/+4sMtJMSeUPazXQCsqpJpwQJ3VsCqyoMonb2rucI",
    "vid": "AFBB0C1D800E44E5B0A61550956D10AF",
    "jarSession": "pLfGHmHiOVKefmNr4%2fD8YQ%3d%3d%3bdXNlcmlkPQ%3d%3d%3bcHNwdjJhY3RfdGltZT0%3d%3bZW1haWx2ZXJpZmllZD0%3d%3bbGFzdGxvZ2luPQ%3d%3d%3bcHNwcmVmY2hrPXk%3d%3bc2lkPQ%3d%3d%3bYWNjZXB0LWNvb2tpZT0%3d%3bY21uZXc9dHJ1ZQ%3d%3d%3bYW5vbj0%3d%3bcHNwc2VvcmVmZXJyZXI9d3d3LnBheXNjYWxlLmNvbQ%3d%3d",
    "_biz_ABTestA": "%5B-1017323179%5D",
    "vs_lift_ai": "95-100",
    "is": "2eaa9e2e-9b37-4393-851a-8d216a343139",
    "iv": "451d9753-d5d8-4f5f-a6b9-13f4d0af29b0",
    "IR_16772": "1722505442936%7C0%7C1722505442936%7C%7C",
    "OptanonConsent": "isGpcEnabled",
    "_biz_nA": "10",
    "_uetsid": "d79f44004fe411ef88409b0b1ae58666",
    "_uetvid": "d79f89f04fe411efa17c5786108784c5",
    "_biz_pendingA": "%5B%5D",
    "_ga": "GA1.2.2070721824.1722502975",
    "vs_conv_ai": "40-44",
    "_ga_ZTV32NLJDL": "GS1.1.1722505370.2.1.1722505449.45.0.0",
    "ai_session": "6tNDG|1722502976140|1722506259218.2",
    "_clsk": "1ce0inr%7C1722506259224%7C11%7C1%7Cw.clarity.ms%2Fcollect"
}

async def payscale_harvest_code(session,url, id):
    source = 'payscale'
    try:
      async with session.get(url,headers = headers , cookies = cookies) as response:
          soup = BeautifulSoup(await response.text(),'lxml')
          res_url = response.url
          # Data collect From the Site
          title_ob = soup.find('h1',class_="rc-sub-nav__title").text.replace('Average','').split('Salary in')
          title = title_ob[0].strip()
          locations = title_ob[1].strip()
          salary_ob = soup.find('div',class_="paycharts__percentile--text")
          year_month = salary_ob.find(class_='Dropdown-placeholder').text.strip('/ ')
          salary_details = re.findall('(\w+)?(.?)(\d+)',salary_ob.text.replace(',',''))[0]

          update_ob = soup.find('div',class_="paycharts__footer").text.split('(')
          update = re.search(r'(\w+ \d+ \d+)',update_ob[1]).group(1)
          salary_count = re.findall('\d+',update_ob[0].replace(',',''))[0]

          low_salary = re.findall(r'\d+k',soup.find('div',class_="percentile-chart__low").text.replace(',',''))[0]
          high_salary = re.findall(r'\d+k',soup.find('div',class_="percentile-chart__high").text.replace(',',''))[0]

          crc_code = salary_details[0]
          symbol = salary_details[1]
          avg_salary = salary_details[2]

          return {'title':title,'location':locations,'crc_code':crc_code,'symbol':symbol,'avg_salary':avg_salary,'month_year':year_month,'low_salary':low_salary,'high_salary':high_salary,'update':update,'id':id,'salary_count':salary_count,'source':source,'res_url':res_url}
    except:
          return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'month_year':None,'low_salary':None,'high_salary':None,'update':None,'id':id,'salary_count':None,'source':source,'res_url':None}
```

---

## Talent.com Data Harvesting

This section defines a function to scrape salary data from Talent.com. It constructs the URL based on job role, city, and country.

```python
async def talent_page_harvest(session,input,id):
    if '//' not in input:
      role, city , country = input
      locaio_dec = city.lower().replace(' ', '+').replace(',','').strip()
      role_dec = role.lower().replace(' ', '+').replace(',','').strip()
      country_codes = await country_codes_fun(country)
      print(country_codes)
      if 'US'==country_codes:
        country_codes = 'www'
      url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}&location={locaio_dec}"
      print(url)

    else:
      url = input


    main_headers = {"authority": "www.talent.com",
                    "method": "GET",
                    "User-Agent":'Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.0.0 Safari/537.36'}
    source = 'talent'
    try:
        async with session.get(url,headers = main_headers) as response:
          soup = BeautifulSoup(await response.text(),'lxml')
          res_url = response.url
          # Data collect From the Site
          title_ob = soup.find('h1','c-section__header-title').text.strip(' \n')
          title = re.split(': Average| Average',title_ob,flags=re.IGNORECASE)[0].strip()

          try:locations = re.split('salary in the|salary in|salary',str(title_ob.lower().split('average')[1]))[1].strip().split(',')[0]
          except:locations = None
          try:avg_salary = soup.find('div',class_="l-card__mainNumber").text.split()[0]
          except:avg_salary = None
          try:symbol = avg_salary[0] if avg_salary[0].isdigit()==False else None
          except:symbol = None
          try:month_year = soup.find('div',class_="l-card__mainNumber").text.split()[-1]
          except:month_year = None
          try:low_salary = soup.find('div',class_="l-card__stats--lowLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
          except:low_salary = None
          try:high_salary = soup.find('div',class_="l-card__stats--highLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
          except:high_salary = None
          try:salay_count = re.findall('\d+',soup.find('div',class_="c-card__stats-based").text)[0]
          except:salay_count = None

          dict_result = {'title':title,'location':locations,'symbol':symbol,'avg_salary':avg_salary,'month_year':month_year,'low_salary':low_salary,'high_salary':high_salary,'id':id,'salary_count':salay_count,'source':source,'res_url':res_url}
          return dict_result
    except:
      return {'title':None,'location':None,'symbol':None,'avg_salary':None,'month_year':None,'low_salary':None,'high_salary':None,'id':id,'salary_count':None,'source':source,'res_url':None}

# Example usage:
# session = aiohttp.ClientSession()
# result = await talent_page_harvest(session,('data scientist','chennai','india'),0)
```

---

## Salary Explorer Data Harvesting

This function scrapes salary data from Salary Explorer.

```python
async def salary_explorer(session,url,id):

    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    source = 'salary explorer'
    async with session.get(url, headers=header) as response:
        status = response.status
        try:
            res_url = response.url
            html = await response.text()
            soup = BeautifulSoup(html, 'lxml')
            heading = soup.find('h1').text
            job, country_year = heading.split('Average Salary in')
            country_year_parts = country_year.strip().split()
            year = country_year_parts.pop()
            country = ' '.join(country_year_parts)

            sal_block = soup.find('div', class_="salaryblock floatedsalary shadow-light")
            sal_term = sal_block.find('div', style="font-size:.8rem;margin-bottom:2px").b.text
            sal_term = sal_term.split()[1]
            if sal_term.endswith('ly'):
                sal_term = sal_term[:-2]
            mth_salary = sal_block.find('div', style="font-size:2.2rem").span.text
            sal_code = sal_block.find('div', style="font-size:2.2rem").find('span', style="color:#1da1f2").text
            low_sal = sal_block.find('span', class_="lowest").b.text
            high_sal = sal_block.find('span', class_="highest").b.text

            return {'title':job,'location':country,'year':year,'month_year':sal_term,'crc_code':sal_code,'avg_salary':mth_salary,'low_salary':low_sal,'high_salary':high_sal,'id':id,'source':source,'res_url':res_url}
        except:
            return {'title':None,'location':None,'year':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

# Example usage:
# url = "https://www.salaryexplorer.com/average-salary-wage-comparison-new-york-financial-data-scientist-t2795j19256"
# session = aiohttp.ClientSession()
# result = await salary_explorer(session, url, 0)
# print(result)
```

---

## Salary Expert Data Harvesting

This function scrapes salary data from SalaryExpert.com.

```python
from os import stat
async def salary_expert(session,input,id):
    if 'http' in input:
        url = input
    else:
        role, city , country = input
        role = role.strip().replace(' ', '-').lower()
        city_str = city.strip().replace(' ', '-').lower().replace(',','')
        url = f'https://www.salaryexpert.com/salary/job/{role}/{city_str}'

    usr_agnt = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    source = 'salary expert'
    async with session.get(url, headers=usr_agnt) as response:
        res_url = response.url
        status = response.status
        try:
            soup = BeautifulSoup(await response.text(), 'lxml')
            link_column = soup.find('div', class_="breadcrumbs")

            key_find = link_column.find_all('li')

            data = [i.a['href'] if i.a else i.text.strip() for i in key_find if i.text.strip().lower() in city.lower() or city.lower() in i.text.strip().lower()]
            if 'http' in data[0]:
                url = data[0]
                async with session.get(url, headers=usr_agnt) as response:
                    soup = BeautifulSoup(await response.text(), 'lxml')

            else:
                soup = soup

            city = link_column.find_all('li')[-1].text.strip()
            section = soup.find('div', class_="card overview-card")
            date_updated = link_column.find('span', string=lambda t: t and "Last Updated" in t).text
            date_updated = date_updated.split(':')[1].strip()
            title = section.find('div', class_="card-header").h1.text
            divider = section.find('div', class_="base").h2.text
            base_salary = divider.strip().replace(',','')

            currency_code = re.search(r'\(\w+\)', base_salary).group().strip('()')
            sal_symbol = re.match(r'^\D', base_salary).group()
            avg_sal_amt = re.sub(r'[^\d.]', '', base_salary)
            time_period = re.search(r'/(\w+)', base_salary).group(1)

            hour_card = section.find('div', class_="hourly").h3#.text.strip()
            hr_salary = hour_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
            hr_salary = re.sub(r'[^\d.]', '', hr_salary)
            hr_time = hour_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

            bonus_card = section.find('div', class_="bonus").h3
            bonus_salary = bonus_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
            bonus_salary = re.sub(r'[^\d.]', '', bonus_salary)
            bonus_time = bonus_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

            range_sal = section.find('div', class_="chart-container")["data-avgjson"].strip('[]')
            range_sal = eval(range_sal)
            entry_sal = range_sal['Entry']
            senior_sal = range_sal['Senior']

            return {'title':title,'location':city,'update':date_updated,'month_year':time_period,'crc_code':currency_code,'avg_salary':avg_sal_amt,'low_salary':entry_sal,'high_salary':senior_sal,'id':id,'source':source,'res_url':res_url}
        except:
            return {'title':None,'location':None,'update':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

# Example usage:
# result = salary_expert(('data scientist','chennai'),0)
```

---

## Salary.com Data Harvesting

This function scrapes salary data from Salary.com.

```python
async def salary_com(session,url,id):
    sal_dict = dict()
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    source = 'salary.com'
    try:
        async with session.get(url, headers=header) as response:
            status = response.status
            res_url = response.url
            soup = BeautifulSoup(await response.text(), 'lxml')
            title = soup.find('h1').text.split('Salary in')[0].strip()
            location = soup.h1.find('span', id="header_location").text.strip()
            avg_sal = soup.find('div', class_="sa-salaryrange-bar-value").text.strip()
            try: crc_code = re.match(r'^\D', avg_sal).group()
            except: symbol = None
            avg_salary = re.sub(r'[^\d.]', '', avg_sal)
            low_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-min").text.strip())
            high_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-max").text.strip())
            id = id

        return {'title':title,'location':location,'crc_code':crc_code,'symbol':symbol,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url}
    except:
        return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}
```

---

## Economic Research Institute (ERI) Data Harvesting

This function scrapes salary data from ERI.com.

```python
async def erieri(session,input,id):
        sal_dict = dict()
        if '//' in input:
            url = input
            city = url.split('/')[-1].replace('-', ' ').strip()
        else:
            role, city , country = input
            role = role.replace(' ', '-').lower()
            city_str = city.replace(' ', '-').lower()
            url = f'https://www.erieri.com/salary/job/{role}/{city_str}'

        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'erieri'
        async with session.get(url, headers=header) as response:
            status = response.status
            res_url = response.url
            sal_dict['id'] = id
            sal_dict['status'] = status
            # try:
            soup = BeautifulSoup(await response.text(), 'lxml')

            section = soup.find('div', class_="row non-mobile")
            path_section = section.find('div', class_="col-md-12")
            key_find = section.find_all('li')

            data = [i.a['href'] if i.a else i.text.strip(' \n>') for i in key_find if i.text.strip(' \n>').lower() in city.lower() or city.lower() in i.text.strip(' \n>').lower()]

            if data:
                if 'http' in data[0]:
                    url = data[0]
                    async with session.get(url, headers=header) as response:
                        soup = BeautifulSoup(await response.text(), 'lxml')
                        section = soup.find('div', class_="row non-mobile")
                else:
                    soup = soup
            else:
                soup = soup

            city = key_find[-1].text.strip()

            title = soup.h1.find('span', class_="job-title").text
            sal_panel = soup.find('div', class_="average-pay-panel")
            sal_part = sal_panel.find('div', class_="aln-ctr annual-salary-label")
            avg_sal_part = sal_part.h2.text
            crc_code = ''.join(re.findall(r'[A-Z]+', avg_sal_part))
            symbol = ''.join(re.findall(r'\p{Sc}', avg_sal_part))
            month_year = sal_part.find('div', class_="average-pay-panel-labels").text
            avg_salary = re.sub(r'[^\d.]', '', avg_sal_part)

            update = section.find('div', class_="col-md-4").text.split(':')[1].strip()

            sal_recap = soup.find('div', id="salaryRecapPanel").p.text
            content = re.findall(r'is between\s*(.*?)\s*\.', sal_recap, re.DOTALL)
            cleaned_text_list = [re.sub(r'[^\w.]', '', text) for text in content]
            low_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[0])
            high_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[1])

            return {'title':title,'location':city,'crc_code':crc_code,'symbol':symbol,'month_year':month_year,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'update':update,'source':source,'res_url':res_url}
        # except:
        #     return {'title':None,'location':None,'crc_code':None,'symbol':None,'month_year':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'update':None,'source':source,'res_url':None}

# Example usage:
# session = aiohttp.ClientSession()
# result = await erieri(session,'https://www.erieri.com/salary/job/software-developer/united-states',0)
```

---

## WorldSalaries.com Data Harvesting

This function scrapes salary data from WorldSalaries.com.

```python
async def world_salaries(session,input,id):
    if 'http' in input:
        url = input
    else:
      role, city , country = input
      role = role.strip().replace(' ', '-').lower()
      country = country.replace(' ', '-').lower()
      url = f'https://worldsalaries.com/average-{role}-salary-in-{country}/'
    source = 'worldsalaries'
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    async with session.get(url, headers=header) as response:
        status = response.status
        res_url = response.url
        sal_dict = dict()
        sal_dict['id'] = id
        sal_dict['status']= status
        if status == 200:
            soup = BeautifulSoup(await response.text(), 'lxml')
            section = soup.find('div', class_="salary-summary box px-5").find_all('div', class_="columns mb-0")
            h1_find = soup.find('h1').text.strip()
            title = h1_find.split('Salary in')[0].strip()
            year = re.search(r'\b\d{4}\b', h1_find).group()
            avg_salary = section[0].find_all('span')[1].text.strip().replace(',','').split()[0]
            low_salary = section[1].find_all('span')[1].text.strip().replace(',','').split()[0]
            high_salary = section[2].find_all('span')[1].text.strip().replace(',','').split()[0]
            crc_code = section[2].find_all('span')[1].text.strip().replace(',','').split()[1]

            return {'title':title,'year':year,'crc_code':crc_code,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url}
        else:
            return {'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}
```

---

### Bing Search Integration

This section includes functions for performing searches on Bing and processing the results to find relevant salary data sources.

```python
from types import NoneType
headers = {'user-agent':'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36'}

async def operation_harvest_code(soup, id):
    try:
        datas = []
        source = None
        for i in soup.find("ol", id="b_results").find_all("li"):
            try:
                title = i.find("h2").find("a").text
                titel_url = i.find("a", class_="tilk").get("href")
            except:
                title = titel_url = None
            try:
                source = i.find("div", class_="tptt").text
            except:
                source = None
            try:
                desc = i.find("div", class_="b_caption").text.strip()
            except:
                desc = None

            if title != None:
                datas.append((title, titel_url, desc, source, id))

    except:
        datas = [(None, None, None, None, id)]
    return datas

async def bing_search_func(id , role, location, country ,source , conditions):

    query_text = f"'{role} in {location}' {' OR '.join(f'site:{i}.com' for i in source)}"
    # return query_text
    query = urllib.parse.quote(query_text)
    url = f"https://www.bing.com/search?q={query}"
    print(url)
    res = requests.get(url,headers = headers)
    soup = BeautifulSoup(res.text, 'html.parser')

    return await operation_harvest_code(soup,0)

async def validate_page(role_data):

    conditions = role_data['keyword']
    rolse_names = role_data['job_role']

    conditions_check = f"""{conditions}"""
    contions_case = conditions_check.replace("OR",",").replace("AND",",").replace("NOT",",")
    rolse_names = eval(contions_case)
    id , role, location, country ,source , conditions = role_data['id'] , role_data['job_role'] , role_data['location'] , role_data['country'] , role_data['source'] , role_data['keyword']
    split_source =[source[i:i + 2] for i in range(0, len(source), 2)]

    result_list = []
    for i in split_source:
        results = await bing_search_func(id , role, location, country ,i , conditions)
        result_list.extend(results)

    listofroles = []
    for i in rolse_names[0][0]:
      for j in rolse_names[0][1]:
        listofroles.append(f"{i.strip()} {j.strip()}")

    maches_result = []
    for role in listofroles:
      for result in result_list:
        if role.lower() in str(result[0]).lower():
          if any(role_key.lower() in role.lower() for role_key in rolse_names[-1])==False:
            if any(domain in result[1].lower() for domain in source):
              maches_result.append(result)

    return maches_result
```

---

## Compiling Results

This section demonstrates how the various harvesting functions can be used together to gather data from multiple sources and then compile the results.

```python
# Searchable functions
# 1. talent_page_harvest , salary_expert , erieri , world_salaries
#Un Searchable functions
# 2. payscale_harvest_code , salary_explorer , salary_com
```

```python
input_df = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/Software Development Engineer (1).xlsx')
input_df['id'] = input_df.index
```

```python
test_input_df = input_df.head(3)
```

```python
test_input_df_bing = input_df.head(3)
test_input_df_bing['source'] = [['payscale','salary','salaryexplorer']] * len(test_input_df_bing)
test_input_df_bing = test_input_df_bing.explode('source')
```

```python
input_details_list = test_input_df[['id','Job Role' ,	'Location',	'Country']].values.tolist()
```

```python
async def gather_results(data_list):
  async with aiohttp.ClientSession() as session:
    tasks = []
    for inp_ob in input_details_list[:3]:
      role_data = (inp_ob[1],inp_ob[2],inp_ob[3])
      print(role_data)
      tasks.append(talent_page_harvest(session, role_data, inp_ob[0]))
      tasks.append(salary_expert(session, role_data,inp_ob[0]))
      tasks.append(erieri(session, role_data, inp_ob[0]))
      tasks.append(world_salaries(session, role_data, inp_ob[0]))
    results = [await task for task in tqdm(tasks)]
  return results
result = await gather_results(input_details_list)
```

```python
get_from_source = pd.json_normalize(result)
```

```python
from_sounot = get_from_source[get_from_source['avg_salary'].isna()][['id', 'source']]
from_sounot_df = pd.merge(from_sounot,test_input_df,on='id',how='left')
```

```python
ready_to_bing_df = pd.concat([from_sounot_df,test_input_df_bing]).sort_values('id')
```

```python
query_part = ready_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':x['source'].to_list(),'keyword':x['Keyword'].values[0],'id':x['id'].values[0]}).to_list()
```

```python
not_get_souserch_list = []
for i in query_part:
    for in_d in input_details_list:
      if i[0]==in_d[3]:
        data = tuple(in_d) + (i[1],)
        not_get_souserch_list.append(data)
```

```python
async def gather_results_bing():
  async with aiohttp.ClientSession() as session:
    tasks = []
    for inp_ob in input_details_list[:2]:
      role_data = (inp_ob[0],inp_ob[1],inp_ob[2])
      tasks.append(payscale_harvest_code(session, role_data , id))
      tasks.append(salary_com(session, role_data , id))
      tasks.append(salary_explorer(session, role_data, id))
    results = [await task for task in tqdm(tasks)]
  return results
result = await gather_results_bing()
```

```python
out_df = pd.json_normalize(result)
```

---

```markdown
# Salary Data Scraping

This document outlines the process of scraping salary data from various websites using Python. The goal is to collect comprehensive salary information for different job roles across various locations.

## Setup and Imports

First, we import the necessary libraries for web scraping, asynchronous operations, and data manipulation.

```python
import requests
import asyncio
import aiohttp
import nest_asyncio
import pandas as pd
from bs4 import BeautifulSoup
from tqdm import tqdm
import re
```

We also import the `regex` library, which provides extended regular expression capabilities.

```python
import regex as re
```

This section also involves reading input data from an Excel file, likely containing job roles and other relevant information.

```python
input_df = pd.read_excel('/content/drive/MyDrive/Zinnov/officials/Tallent_Sencondary_source_harvest/inputs/Software Development Engineer.xlsx')
input_df['refer_id'] = input_df.index
```

## Salary Explorer

This section focuses on scraping salary data from `salaryexplorer.com`.

### `salary_explorer` Function

The `salary_explorer` function takes a list containing the URL, city, and an ID as input. It asynchronously fetches the HTML content of the given URL, parses it using BeautifulSoup, and extracts salary-related information.

```python
async def salary_explorer(input):
    url, city, id = input
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=header) as response:
            status = response.status
            if status == 200:
                html = await response.text()
                soup = BeautifulSoup(html, 'lxml')
                heading = soup.find('h1').text
                job, country_year = heading.split('Average Salary in')
                country_year_parts = country_year.strip().split()
                year = country_year_parts.pop()
                country = ' '.join(country_year_parts)

                sal_block = soup.find('div', class_="salaryblock floatedsalary shadow-light")
                sal_term = sal_block.find('div', style="font-size:.8rem;margin-bottom:2px").b.text
                sal_term = sal_term.split()[1]
                if sal_term.endswith('ly'):
                    sal_term = sal_term[:-2]
                mth_salary = sal_block.find('div', style="font-size:2.2rem").span.text
                sal_code = sal_block.find('div', style="font-size:2.2rem").find('span', style="color:#1da1f2").text
                low_sal = sal_block.find('span', class_="lowest").b.text
                high_sal = sal_block.find('span', class_="highest").b.text
                return job, country, year, sal_term, sal_code, mth_salary, low_sal, high_sal, id, status
            else:
                print(status)
                return (None,)*8, status, id
```

### Data Collection for Salary Explorer

The `link_lst` variable holds a list of URLs and associated city names and IDs. The code then iterates through this list, calling the `salary_explorer` function for each item and storing the results.

```python
explore_data = []
link_lst = [['https://www.salaryexplorer.com/average-salary-wage-comparison-new-york-software-engineer-s99j836', 'New York', 1],
            ['https://www.salaryexplorer.com/average-salary-wage-comparison-india-software-engineer-c100j836', 'India', 2],
            ['https://www.salaryexplorer.com/average-salary-wage-comparison-russia-developer-programmer-c179j783', 'Russia', 3],
            ['https://www.salaryexplorer.com/average-salary-wage-comparison-australia-software-developer-c13j11248', 'Australia', 4],
            ['https://www.salaryexplorer.com/average-salary-wage-comparison-pakistan-software-engineer-c164j836', 'Paksitan', 5],
            ]
for i in tqdm(link_lst):
  exp_data = await salary_explorer(i)
  explore_data.append(exp_data)
```

The collected data is then converted into a Pandas DataFrame.

```python
explore_df = pd.DataFrame(exp_data, columns=['Job', 'Country', 'Year', 'Month/Yr', 'Currency Code', 'Avg_salary', 'Low_salary', 'High_salary', 'refer_id', 'Status'])
```

The `explore_data` list is also displayed.

```python
explore_data
```

## Salary Expert

This section deals with scraping salary data from `salaryexpert.com`.

### `salary_expert` Function

The `salary_expert` function takes a list with role, city, and ID. It constructs the appropriate URL based on the input and asynchronously fetches the webpage. It then parses the HTML to extract detailed salary information, including average, hourly, and bonus salaries, as well as salary ranges.

```python
input_list = [['https://www.salaryexpert.com/salary/job/software-developer/japan/tokyo', 'Tokyo', 1],
              ['https://www.salaryexpert.com/salary/job/software-developer/pakistan', 'Pakistan', 2,],
              ['https://www.salaryexpert.com/salary/job/software-developer/united-states/new-york/new-york-manhattan', 'Greater New York', 3],
              ['https://www.salaryexpert.com/salary/job/software-developer/united-states/new-york/new-york-manhattan','Manhattan', 4],
              ['https://www.salaryexpert.com/salary/job/software-developer/india','India', 5]]

from os import stat
async def salary_expert(input):
    role, city, id = input
    if 'http' in role:
        url = role
    else:
        role = role.replace(' ', '-').lower()
        city_str = city.replace(' ', '-').lower().replace(',','')
        url = f'https://www.salaryexpert.com/salary/job/{role}/{city_str}'
    usr_agnt = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=usr_agnt) as response:
            status = response.status
            if status == 200:
                soup = BeautifulSoup(await response.text(), 'lxml')
                link_column = soup.find('div', class_="breadcrumbs")
                key_find = link_column.find_all('li')

                data = [i.a['href'] if i.a else i.text.strip() for i in key_find if i.text.strip().lower() in city.lower() or city.lower() in i.text.strip().lower()]
                if 'http' in data[0]:
                    url = data[0]
                    async with session.get(url, headers=usr_agnt) as response:
                        soup = BeautifulSoup(await response.text(), 'lxml')
                        link_column = soup.find('div', class_="breadcrumbs")
                else:
                    soup = soup
                section = soup.find('div', class_="card overview-card")
                date_updated = link_column.find('span', string=lambda t: t and "Last Updated" in t).text
                date_updated = date_updated.split(':')[1].strip()
                title = section.find('div', class_="card-header").h1.text
                divider = section.find('div', class_="base").h2.text
                base_salary = divider.strip().replace(',','')

                currency_code = re.search(r'\(\w+\)', base_salary).group().strip('()')
                sal_symbol = re.match(r'^\D', base_salary).group()
                avg_sal_amt = re.sub(r'[^\d.]', '', base_salary)
                time_period = re.search(r'/(\w+)', base_salary).group(1)

                hour_card = section.find('div', class_="hourly").h3#.text.strip()
                hr_salary = hour_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                hr_salary = re.sub(r'[^\d.]', '', hr_salary)
                hr_time = hour_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                bonus_card = section.find('div', class_="bonus").h3
                bonus_salary = bonus_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                bonus_salary = re.sub(r'[^\d.]', '', bonus_salary)
                bonus_time = bonus_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                range_sal = section.find('div', class_="chart-container")["data-avgjson"].strip('[]')
                range_sal = eval(range_sal)
                entry_sal = range_sal['Entry']
                senior_sal = range_sal['Senior']

                return title, currency_code, sal_symbol, time_period, avg_sal_amt, hr_time, hr_salary, bonus_time, bonus_salary, entry_sal, senior_sal, date_updated, id, status
            else:
                print(response.status)
                return (None,)*11 + (id, status)
```

### Data Collection for Salary Expert

The code iterates through `input_list`, calling `salary_expert` and appending the results to `collect_expert`. A small delay is introduced between requests to avoid overwhelming the server.

```python
collect_expert = []
bar = tqdm(total = len(input_list), desc='Progressing...')
bar.clear()
for input in (input_list):
  collect_expert.append(await salary_expert(input))
  bar.update(1)
  if bar.n % 2==0:
    await asyncio.sleep(.7)
```

The collected data is then presented in a Pandas DataFrame.

```python
expert_df = pd.DataFrame(collect_expert, columns = ['Title', 'Currency_code', 'Symbol', 'Month/Year', 'Average_Amount', 'Hourly', 'Hr_Salary', 'Bonus_Period', 'Bonus_Salary', 'Entry_Price', 'Senior_Price', 'Date', 'refer_id', 'Status'])
expert_df
```

## Salary.com

This section focuses on scraping salary data from `salary.com`.

### `salary_com` Function

The `salary_com` function takes a URL, city, and ID. It asynchronously fetches the webpage, parses it, and extracts the role, city, average salary, minimum salary, and maximum salary.

```python
async def salary_com(input):
    sal_dict = dict()
    url, city, id = input
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=header) as response:
            status = response.status
            sal_dict['id'] = id
            sal_dict['status'] = status
            if status == 200:
                soup = BeautifulSoup(await response.text(), 'lxml')
                sal_dict['role'] = soup.find('h1').text.split('Salary in')[0].strip()
                sal_dict['city'] = soup.h1.find('span', id="header_location").text.strip()
                avg_sal = soup.find('div', class_="sa-salaryrange-bar-value").text.strip()
                try: sal_dict['sal_symbol'] = re.match(r'^\D', avg_sal).group()
                except: sal_dict['sal_symbol'] = None
                sal_dict['avg_sal'] = re.sub(r'[^\d.]', '', avg_sal)
                sal_dict['min_sal'] = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-min").text.strip())
                sal_dict['max_sal'] = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-max").text.strip())

                return sal_dict

            else:
                print(status, e)
                return sal_dict
```

### Data Collection for Salary.com

The `sal_com_input_list` contains the URLs and associated information for `salary.com`. The code iterates through this list, calling `salary_com` and storing the results.

```python
sal_com_input_list = [['https://www.salary.com/research/salary/general/software-engineer-salary', 'United States', 1],
                      ['https://www.salary.com/research/in-salary/benchmark/software-engineer-i-salary/in', 'India', 2],
                      ['https://www.salary.com/research/in-salary/benchmark/data-scientist-i-salary/in', 'India', 3],
                      ['https://www.salary.com/research/in-salary/benchmark/software-engineer-i-salary/in/chennai', 'Chennai, India', 4],
                      ['https://www.salary.com/research/salary/general/software-engineer-salary/new-york-ny', 'New York', 5]]

salary_com_data = []
for i in tqdm(sal_com_input_list):
    salary_com_data.append(await salary_com(i))
```

The collected data is then converted into a Pandas DataFrame.

```python
salary_com_df = pd.DataFrame(salary_com_data)
salary_com_df
```

## Economic Research Institute

This section focuses on scraping data from `erieri.com`.

### `erieri` Function

The `erieri` function takes a role, city, and ID. It constructs the URL and asynchronously fetches the webpage. It then parses the HTML to extract salary details, including currency code, salary amount, and time period.

```python
async def erieri(input):
    sal_dict = dict()
    role, city, id = input
    if 'http' in role:
        url = role
    else:
        role = role.replace(' ', '-').lower()
        city_str = city.replace(' ', '-').lower()
        url = f'https://www.erieri.com/salary/job/{role}/{city_str}'
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=header) as response:
            status = response.status
            sal_dict['id'] = id
            sal_dict['status'] = status
            if status == 200:
                soup = BeautifulSoup(await response.text(), 'lxml')

                section = soup.find('div', class_="row non-mobile")
                path_section = section.find('div', class_="col-md-12")
                key_find = section.find_all('li')
                data = [i.a['href'] if i.a else i.text.strip(' \n>') for i in key_find if i.text.strip(' \n>').lower() in city.lower() or city.lower() in i.text.strip(' \n>').lower()]
                if data:
                    if 'http' in data[0]:
                        url = data[0]
                        async with session.get(url, headers=header) as response:
                            soup = BeautifulSoup(await response.text(), 'lxml')
                            section = soup.find('div', class_="row non-mobile")
                    else:
                        soup = soup
                else:
                    soup = soup
                sal_dict['role'] = soup.h1.find('span', class_="job-title").text

                sal_panel = soup.find('div', class_="average-pay-panel")
                sal_part = sal_panel.find('div', class_="aln-ctr annual-salary-label")
                avg_sal_part = sal_part.h2.text
                sal_dict['crcy_code'] = ''.join(re.findall(r'[A-Z]+', avg_sal_part))
                sal_dict['crcy_symbol'] = ''.join(re.findall(r'\p{Sc}', avg_sal_part))
                sal_dict['sal_type'] = sal_part.find('div', class_="average-pay-panel-labels").text
                sal_dict['sal_amt'] = re.sub(r'[^\d.]', '', avg_sal_part)

                sal_dict['date_updated'] = section.find('div', class_="col-md-4").text.split(':')[1].strip()

                hrly_part = sal_panel.find('div', class_="hourly-salary-label")
                hrly_sal_part = hrly_part.h2.text.strip()
                sal_dict['hrly_time'] = ''.join(re.findall(r'[a-z]+', hrly_sal_part))#hrly_sal_part.split('/')[1].strip()
                sal_dict['hrly_type'] = hrly_part.find('div', class_="average-pay-panel-labels").text.strip()
                sal_dict['hrly_sal'] = re.sub(r'[^\d.]', '', hrly_sal_part)

                bonus_part = sal_panel.find('div', class_="bonus-label")
                sal_dict['bonus_sal'] = re.sub(r'[^\d.]', '', bonus_part.h2.text.strip())
                sal_dict['bonus_type'] = bonus_part.find('div', class_="average-pay-panel-labels").text.strip()

                sal_recap = soup.find('div', id="salaryRecapPanel").p.text
                content = re.findall(r'is between\s*(.*?)\s*\.', sal_recap, re.DOTALL)
                cleaned_text_list = [re.sub(r'[^\w.]', '', text) for text in content]
                sal_dict['min_salary'] = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[0])
                sal_dict['max_salary'] = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[1])

                return sal_dict

            else:
                print(status)
                return sal_dict
```

## WorldSalaries.com

This section covers scraping data from `worldsalaries.com`.

### `world_salaries` Function

The `world_salaries` function constructs a URL based on the role and country, fetches the webpage, and extracts salary information.

```python
async def world_salaries(input):
    role, country, id = input
    role = role.strip().replace(' ', '-').lower()
    country = country.replace(' ', '-').lower()
    url = f'https://worldsalaries.com/average-{role}-salary-in-{country}/'
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, headers=header) as response:
            status = response.status
            sal_dict = dict()
            sal_dict['id'] = id
            sal_dict['status']= status
            if status == 200:
                soup = BeautifulSoup(await response.text(), 'lxml')
                section = soup.find('div', class_="salary-summary box px-5").find_all('div', class_="columns mb-0")
                h1_find = soup.find('h1').text.strip()
                sal_dict['role'] = h1_find.split('Salary in')[0].strip()
                sal_dict['year'] = re.search(r'\b\d{4}\b', h1_find).group()
                sal_dict[section[0].find_all('span')[0].text.split()[0]] = section[0].find_all('span')[1].text.strip().replace(',','').split()[0]
                sal_dict[section[1].find_all('span')[0].text.split()[0]] = section[1].find_all('span')[1].text.strip().replace(',','').split()[0]
                sal_dict[section[2].find_all('span')[0].text.split()[0]] = section[2].find_all('span')[1].text.strip().replace(',','').split()[0]
                sal_dict['currency_code'] = section[2].find_all('span')[1].text.strip().replace(',','').split()[1]

                return sal_dict
            else:
                print(status)
                return sal_dict
```

### Data Collection for WorldSalaries.com

The `test_input_df` is prepared by selecting and dropping duplicates from the original `input_df`. Then, the code iterates through this DataFrame, calling `world_salaries` for each row and storing the results.

```python
test_input_df = input_df[['Job Role', 'Country', 'refer_id']].drop_duplicates()

wrd_salaries_input = [['Software Developer', 'United States', 1],
                  ['Electrician', 'South Africa', 2],
                  ['Software Developer', 'United States', 3],
                  ['Accountant', 'India', 4]]
wrd_output = []
for world in tqdm(test_input_df.itertuples(), total = len(test_input_df)):
  # print(world[0])
    wrd_data = await world_salaries(world)
    wrd_output.append(wrd_data)
```

The variable `world[2]` is accessed.

```python
world[2]
```

The collected data from `world_salaries` is then displayed.

```python
wrd_output
```

Finally, the output is converted into a Pandas DataFrame for better analysis.

```python
pd.DataFrame(wrd_output)
```
```

---

```markdown
# Cost Harvest Code

This notebook outlines a process for harvesting cost-of-talent data from various online sources. It includes setup, data collection functions for different websites, and a workflow for processing and consolidating the harvested data.

## Setup and Dependencies

First, we install the necessary Python libraries, including `bota`, `botasaurus`, and `fake-useragent`. We also set up Google Chrome and its dependencies, which are often required for web scraping tasks.

```python
!python -m pip install bota botasaurus botasaurus-api botasaurus-requests botasaurus-driver bota botasaurus-proxy-authentication botasaurus-server --upgrade -q
```

```python
# Install Google Chrome
!wget https://dl.google.com/linux/direct/google-chrome-stable_current_amd64.deb
!dpkg -i google-chrome-stable_current_amd64.deb
!apt-get -f install
!sudo apt-get install xvfb
```

Next, we import essential Python libraries for web scraping, asynchronous operations, and data manipulation.

```python
import requests
import asyncio
import aiohttp
import nest_asyncio
import pandas as pd
from bs4 import BeautifulSoup
from botasaurus.user_agent import UserAgent

from tqdm import tqdm
import re
import regex
import urllib
nest_asyncio.apply()
tqdm.pandas()



import botasaurus
from botasaurus.request import request, Request
from botasaurus.soupify import soupify
from botasaurus.browser import browser, Driver
```

We also install the `fake-useragent` library to generate realistic user-agent strings.

```python
!pip install fake-useragent
```

```python
from fake_useragent import UserAgent
```

### Country Code Mapping

A dictionary is defined to map country names to their corresponding ISO 3166-1 alpha-2 country codes. This is useful for constructing URLs for international websites.

```python
country_codes_dict = { "Brazil": "BR", "China": "CN", "United Kingdom": "GB", "Poland": "PL", "Australia": "AU", "France": "FR", "Colombia": "CO", "Canada": "CA", "Germany": "DE", "Switzerland": "CH", "Sweden": "SE", "Netherlands": "NL", "Hungary": "HU", "Romania": "RO", "United States": "US", "Spain": "ES", "Belgium": "BE", "Italy": "IT", "India": "IN", "Paraguay": "PY", "Bangladesh": "BD", "Argentina": "AR", "Indonesia": "ID", "Türkiye": "TR", "Mexico": "MX", "Portugal": "PT", "Puerto Rico": "PR", "Slovenia": "SI", "Ecuador": "EC", "Denmark": "DK", "Czechia": "CZ", "Pakistan": "PK", "Algeria": "DZ", "Bulgaria": "BG", "Vietnam": "VN", "Japan": "JP", "New Zealand": "NZ", "Nepal": "NP", "Lithuania": "LT", "Egypt": "EG", "Austria": "AT", "Finland": "FI", "Greece": "GR", "Morocco": "MA", "Iran": "IR", "Thailand": "TH", "Peru": "PE", "Angola": "AO", "South Africa": "ZA", "Russia": "RU", "Nigeria": "NG", "Norway": "NO", "Ghana": "GH", "Chad": "TD", "Rwanda": "RW", "Guatemala": "GT", "Mali": "ML", "Singapore": "SG", "Benin": "BJ", "Dominican Republic": "DO", "South Korea": "KR", "Albania": "AL", "Croatia": "HR", "Tunisia": "TN", "Slovakia": "SK", "Jordan": "JO", "Sri Lanka": "LK", "Belarus": "BY", "Venezuela": "VE", "North Macedonia": "MK", "Guinea": "GN", "Botswana": "BW", "Ireland": "IE", "Syria": "SY", "Saudi Arabia": "SA", "Uganda": "UG", "Marshall Islands": "MH", "Chile": "CL", "Cambodia": "KH", "Democratic Republic of the Congo": "CD", "Faroe Islands": "FO", "Sierra Leone": "SL", "Iraq": "IQ", "Bosnia and Herzegovina": "BA", "Zimbabwe": "ZW", "Tanzania": "TZ", "Cayman Islands": "KY", "Cameroon": "CM", "Isle of Man": "IM", "Zambia": "ZM", "Suriname": "SR", "Åland Islands": "AX", "Nicaragua": "NI", "Gibraltar": "GI", "Madagascar": "MG", "Philippines": "PH", "Jersey": "JE", "Fiji": "FJ", "Turkmenistan": "TM", "Lesotho": "LS", "Iceland": "IS", "Laos": "LA", "Kazakhstan": "KZ", "Mozambique": "MZ", "Martinique": "MQ", "Gabon": "GA", "Costa Rica": "CR", "Honduras": "HN", "Oman": "OM", "Latvia": "LV", "Republic of the Congo": "CG", "Armenia": "AM", "Macao": "MO", "Guam": "GU", "Dominica": "DM", "Guyana": "GY", "Seychelles": "SC", "Andorra": "AD", "Serbia": "RS", "Estonia": "EE", "South Sudan": "SS", "El Salvador": "SV", "Maldives": "MV", "Kenya": "KE", "Afghanistan": "AF", "Mauritania": "MR", "Burundi": "BI", "Cyprus": "CY", "Uruguay": "UY", "Panama": "PA", "Yemen": "YE", "Burkina Faso": "BF", "Papua New Guinea": "PG", "Tajikistan": "TJ", "Moldova": "MD", "Trinidad and Tobago": "TT", "Kyrgyzstan": "KG", "Taiwan": "TW", "Ethiopia": "ET", "Comoros": "KM", "Malta": "MT", "Bhutan": "BT", "Mauritius": "MU", "Malaysia": "MY", "French Guiana": "GF", "Eswatini": "SZ", "Senegal": "SN", "Lebanon": "LB", "The Gambia": "GM", "Somalia": "SO", "Georgia": "GE", "Azerbaijan": "AZ", "Uzbekistan": "UZ", "Northern Mariana Islands": "MP", "United Arab Emirates": "AE", "Equatorial Guinea": "GQ", "New Caledonia": "NC", "Bolivia": "BO", "Mongolia": "MN", "Luxembourg": "LU", "Malawi": "MW", "Myanmar (Burma)": "MM", "Niger": "NE", "Israel": "IL", "U.S. Virgin Islands": "VI", "Ukraine": "UA", "Réunion": "RE", "Kuwait": "KW", "Jamaica": "JM", "Sudan": "SD", "Namibia": "NA", "American Samoa": "AS", "Libya": "LY", "Cabo Verde": "CV", "Bahrain": "BH", "Greenland": "GL", "Guernsey": "GG", "Guadeloupe": "GP", "San Marino": "SM", "Saint Lucia": "LC", "Liberia": "LR", "Montenegro": "ME", "Brunei": "BN", "Curaçao": "CW", "The Bahamas": "BS", "Palau": "PW", "Cuba": "CU", "Micronesia": "FM", "Haiti": "HT", "Turks and Caicos Islands": "TC", "Liechtenstein": "LI", "Aruba": "AW", "Barbados": "BB", "Togo": "TG", "Qatar": "QA", "Hong Kong": "HK", "Bermuda": "BM", "Monaco": "MC", "British Virgin Islands": "VG", "Saint Vincent and the Grenadines": "VC" }

async def country_codes_fun(country):
    country = country.strip().title()  # Normalize country name input
    if country in country_codes_dict:
        return country_codes_dict[country]
    else:
        return None
```

Let's test the `country_codes_fun` to ensure it works correctly.

```python
await country_codes_fun('United kingdom')
```

### Logging Configuration

To manage potential errors and messages during the scraping process, we configure the logging module. This setup suppresses most messages, only showing critical ones, which can be helpful for focusing on significant issues.

```python
import logging

# Set up the root logger
logger = logging.getLogger()
logger.setLevel(logging.CRITICAL)

# Create a handler that writes log messages to a file or console
handler = logging.StreamHandler()
handler.setLevel(logging.CRITICAL)  # Set level for the handler
logger.addHandler(handler)

# Example code that might generate errors
logger.error("This error will not be shown")
logger.critical("This critical message will be shown")
```

A list `avoid_duplicata_url` is initialized to keep track of URLs that have already been processed, preventing redundant requests.

```python
avoid_duplicata_url = []
```

## Website-Specific Scraping Functions

This section defines asynchronous functions to scrape data from different salary-related websites. Each function is designed to extract specific information like job title, location, average salary, and other relevant details.

### Payscale

The `scrape_heading_task` function uses `botasaurus` to fetch the title of a given URL.

```python
from botasaurus.browser import browser, Driver, AsyncQueueResult
```

```python
@browser(async_queue=True,profile="nnnn", tiny_profile=True, reuse_driver=True)
def scrape_heading_task(driver: Driver, data):
    if driver.config.is_new:
        driver.google_get(data, bypass_cloudflare=True)
    response = driver.requests.get(data)
    response.raise_for_status()
    soup = soupify(response)
    print(soup.find('title').text)
    return {"html": soup.find('title').text}

# result = scrape_heading_task(["https://www.payscale.com/research/AU/Job=Data_Analyst/Salary"]*20)
```

A list of country codes is prepared, and then URLs for Payscale are generated for each country code.

```python
counrty_code = ['AD', 'AE', 'AF', 'AG', 'AI', 'AL', 'AM', 'AO', 'AR', 'AS', 'AT', 'AU', 'AW', 'AX', 'AZ', 'BA', 'BB', 'BD', 'BE', 'BF', 'BG', 'BH', 'BI', 'BJ', 'BL', 'BM', 'BN', 'BO', 'BQ', 'BR', 'BS', 'BT', 'BV', 'BW', 'BY', 'BZ', 'CA', 'CC', 'CD', 'CF', 'CG', 'CH', 'CI', 'CK', 'CL', 'CM', 'CN', 'CO', 'CR', 'CU', 'CV', 'CW', 'CX', 'CY', 'CZ', 'DE', 'DJ', 'DK', 'DM', 'DO', 'DZ', 'EC', 'EE', 'EG', 'EH', 'ER', 'ES', 'ET', 'FI', 'FJ', 'FM', 'FO', 'FR', 'GA', 'GB', 'GD', 'GE', 'GF', 'GG', 'GH', 'GI', 'GL', 'GM', 'GN', 'GP', 'GQ', 'GR', 'GT', 'GU', 'GW', 'GY', 'HK', 'HM', 'HN', 'HR', 'HT', 'HU', 'ID', 'IE', 'IL', 'IM', 'IN', 'IO', 'IQ', 'IR', 'IS', 'IT', 'JE', 'JM', 'JO', 'JP', 'KE', 'KG', 'KH', 'KI', 'KM', 'KN', 'KP', 'KR', 'KW', 'KY', 'KZ', 'LA', 'LB', 'LC', 'LI', 'LK', 'LR', 'LS', 'LT', 'LU', 'LV', 'LY', 'MA', 'MC', 'MD', 'ME', 'MF', 'MG', 'MH', 'MK', 'ML', 'MM', 'MN', 'MO', 'MP', 'MQ', 'MR', 'MS', 'MT', 'MU', 'MV', 'MW', 'MX', 'MY', 'MZ', 'NA', 'NC', 'NE', 'NF', 'NG', 'NI', 'NL', 'NO', 'NP', 'NR', 'NU', 'NZ', 'OM', 'PA', 'PE', 'PF', 'PG', 'PH', 'PK', 'PL', 'PM', 'PN', 'PR', 'PT', 'PW', 'PY', 'QA', 'RE', 'RO', 'RS', 'RU', 'RW', 'SA', 'SB', 'SC', 'SD', 'SE', 'SG', 'SH', 'SI', 'SJ', 'SK', 'SL', 'SM', 'SN', 'SO', 'SR', 'SS', 'ST', 'SV', 'SX', 'SY', 'SZ', 'TC', 'TD', 'TF', 'TG', 'TH', 'TJ', 'TK', 'TL', 'TM', 'TN', 'TO', 'TR', 'TT', 'TV', 'TZ', 'UA', 'UG', 'UM', 'US', 'UY', 'UZ', 'VA', 'VC', 'VE', 'VG', 'VI', 'VN', 'VU', 'WF', 'WS', 'XK', 'YE', 'YT', 'ZA', 'ZM', 'ZW']
```

```python
urls = [f"https://www.payscale.com/research/{i}/Job=Data_Analyst/Salary" for i in counrty_code]
```

The `scrape_heading_task` is then used to process these URLs.

```python
scrape_place_obj: AsyncQueueResult = scrape_heading_task()
scrape_place_obj.put(urls)
results = scrape_place_obj.get()
```

```python

```

### Cookie and Header Management

To mimic a real browser and bypass potential anti-scraping measures, we utilize cookies and headers. An instance of `UserAgent` is created to generate dynamic user-agent strings.

```python
ua = UserAgent()
```

```python
import requests

cookies = {
    'optimizelyEndUserId': 'oeu1722502972713r0.6141251438873561',
    'cookieVersion': '3',
    '_gcl_au': '1.1.1856313824.1722502975',
    '_biz_uid': '01ef8b8dd0ce4a3ed92d9762a54e6cd3',
    '_mkto_trk': 'id:233-EVV-192&token:_mch-payscale.com-1722502976072-57344',
    '_biz_flagsA': '%7B%22Version%22%3A1%2C%22ViewThrough%22%3A%221%22%2C%22XDomain%22%3A%221%22%2C%22Mkto%22%3A%221%22%7D',
    'cb_user_id': 'null',
    'cb_group_id': 'null',
    'cb_anonymous_id': '%229c6427be-af4a-4a5f-98dc-36db1d184876%22',
    'vs_vid': 'OXAk6gjQwsXzp',
    'drift_aid': 'b3803245-6e0f-416e-bcaa-b48d175f989e',
    'driftt_aid': 'b3803245-6e0f-416e-bcaa-b48d175f989e',
    'jarLong': 'l1%2bZWGQIxEzHWw6z4V9aPw%3d%3d%3bbGFzdHNlc3Npb25pZD0%3d%3bZW1haWw9%3bdj1BRkJCMEMxRDgwMEU0NEU1QjBBNjE1NTA5NTZEMTBBRg%3d%3d',
    'clear-cookies': 'true',
    '_fbp': 'fb.1.1722505384224.5899875111088400',
    '_biz_ABTestA': '%5B-1017323179%5D',
    'aws-waf-token': '28ec0869-c211-46b0-841e-5743283aacc4:BgoAeC42kMnxAAAA:yxbKE8Kt1VXp8cHLSZ7m2TwfkkmxNWc0tsUb8Nfy0Yvh5kFfRfcydFmLQCqMablIsymhMGbjie4M48eQEDbo5b86FF2sB22WZp7WEyz2aYTRcqb7dIlEQPP6cL5m5tfPXfT5xY9WwxncpeNBiiD3IOABtuIprIdTJSMRuNhk9lz5g4uV3fLeJJ9VCrAGla83KXG0',
    'client-origin': 'non-eu',
    'ai_user': 'W+Bmg|2024-09-10T07:53:23.624Z',
    '_gid': 'GA1.2.1091851667.1725954804',
    '_clck': '1fek4ji%7C2%7Cfp2%7C0%7C1674',
    'isLoggedIn': 'false',
    'hasReport': 'false',
    '_gd_visitor': '89b88b91-180a-47af-89e6-1b570f53dd37',
    '_gd_session': '2340e150-acc3-4d20-86d4-b9520f575915',
    '_an_uid': '4310700735673372716',
    'vs_sid': 'JG6b9WjGAsL6P',
    '__gads': 'ID=9b96f27ac4cdb6f0:T=1722502976:RT=1725954805:S=ALNI_MY91Pm03T_preioxMRycV0jT8qG6A',
    '__gpi': 'UID=00000eb0daa0494d:T=1722502976:RT=1725954805:S=ALNI_MZgpFUIxN9WSsL7JG2LHjrDvgVKrw',
    '__eoi': 'ID=e9de9508df7394fd:T=1722502976:RT=1725954805:S=AA-AfjZiACfjNseM1VdfIJmPiexr',
    'IR_gbd': 'payscale.com',
    '__AntiXsrfToken': '4a63ea3c4ad64024976b74cc778dae6e',
    'jarSession': 'bZ43mWshitKQQuZSh4FlYg%3d%3d%3bc2lkPQ%3d%3d%3bYW5vbj0%3d%3bcHNwcmVmY2hrPXk%3d%3bc21uZXc9dHJ1ZQ%3d%3d%3bcHNwc2VvcmVmZXJyZXI9d3d3LnBheXNjYWxlLmNvbQ%3d%3d',
    'vid': 'AFBB0C1D800E44E5B0A61550956D10AF',
    'vs_lift_ai': '65-69',
    'vs_intent': 'High',
    'vs_conv_ai': '70-74',
    'is': '72ccbf26-3843-40fb-be08-59fa9cf7952e',
    'iv': '451d9753-d5d8-4f5f-a6b9-13f4d0af29b0',
    'IR_16772': '1725954862184%7C0%7C1725954862184%7C%7C',
    'OptanonConsent': 'isGpcEnabled=0&datestamp=Tue+Sep+10+2024+13%3A24%3A22+GMT%2B0530+(India+Standard+Time)&version=6.18.0&isIABGlobal=false&hosts=&landingPath=https%3A%2F%2Fwww.payscale.com%2Fresearch%2FAU%2FJob%3DData_Analyst%2FSalary&groups=C0005%3A1%2CC0004%3A1%2CC0003%3A1%2CC0002%3A1%2CC0001%3A1',
    '_biz_nA': '35',
    '_uetsid': 'c15c27506f4911efb935df32c3f51073',
    '_uetvid': 'd79f89f04fe411efa17c5786108784c5',
    '_biz_pendingA': '%5B%5D',
    '_ga': 'GA1.2.2070721824.1722502975',
    '_ga_ZTV32NLJDL': 'GS1.1.1725954803.7.1.1725954862.1.0.0',
    'ai_session': 'Jw5sP|1725954803827|1725954863237.7',
}

headers = {
    'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
    'accept-language': 'en-US,en;q=0.9',
    'cache-control': 'max-age=0',
    # 'cookie': 'optimizelyEndUserId=oeu1722502972713r0.6141251438873561; cookieVersion=3; _gcl_au=1.1.1856313824.1722502975; _biz_uid=01ef8b8dd0ce4a3ed92d9762a54e6cd3; _mkto_trk=id:233-EVV-192&token:_mch-payscale.com-1722502976072-57344; _biz_flagsA=%7B%22Version%22%3A1%2C%22ViewThrough%22%3A%221%22%2C%22XDomain%22%3A%221%22%2C%22Mkto%22%3A%221%22%7D; cb_user_id=null; cb_group_id=null; cb_anonymous_id=%229c6427be-af4a-4a5f-98dc-36db1d184876%22; vs_vid=OXAk6gjQwsXzp; drift_aid=b3803245-6e0f-416e-bcaa-b48d175f989e; driftt_aid=b3803245-6e0f-416e-bcaa-b48d175f989e; jarLong=l1%2bZWGQIxEzHWw6z4V9aPw%3d%3d%3bbGFzdHNlc3Npb25pZD0%3d%3bZW1haWw9%3bdj1BRkJCMEMxRDgwMEU0NEU1QjBBNjE1NTA5NTZEMTBBRg%3d%3d; clear-cookies=true; _fbp=fb.1.1722505384224.5899875111088400; _biz_ABTestA=%5B-1017323179%5D; aws-waf-token=28ec0869-c211-46b0-841e-5743283aacc4:BgoAeC42kMnxAAAA:yxbKE8Kt1VXp8cHLSZ7m2TwfkkmxNWc0tsUb8Nfy0Yvh5kFfRfcydFmLQCqMablIsymhMGbjie4M48eQEDbo5b86FF2sB22WZp7WEyz2aYTRcqb7dIlEQPP6cL5m5tfPXfT5xY9WwxncpeNBiiD3IOABtuIprIdTJSMRuNhk9lz5g4uV3fLeJJ9VCrAGla83KXG0; client-origin=non-eu; ai_user=W+Bmg|2024-09-10T07:53:23.624Z; _gid=GA1.2.1091851667.1725954804; _clck=1fek4ji%7C2%7Cfp2%7C0%7C1674; isLoggedIn=false; hasReport=false; _gd_visitor=89b88b91-180a-47af-89e6-1b570f53dd37; _gd_session=2340e150-acc3-4d20-86d4-b9520f575915; _an_uid=4310700735673372716; vs_sid=JG6b9WjGAsL6P; __gads=ID=9b96f27ac4cdb6f0:T=1722502976:RT=1725954805:S=ALNI_MY91Pm03T_preioxMRycV0jT8qG6A; __gpi=UID=00000eb0daa0494d:T=1722502976:RT=1725954805:S=ALNI_MZgpFUIxN9WSsL7JG2LHjrDvgVKrw; __eoi=ID=e9de9508df7394fd:T=1722502976:RT=1725954805:S=AA-AfjZiACfjNseM1VdfIJmPiexr; IR_gbd=payscale.com; __AntiXsrfToken=4a63ea3c4ad64024976b74cc778dae6e; jarSession=bZ43mWshitKQQuZSh4FlYg%3d%3d%3bc2lkPQ%3d%3d%3bYW5vbj0%3d%3bcHNwcmVmY2hrPXk%3d%3bc21uZXc9dHJ1ZQ%3d%3d%3bcHNwc2VvcmVmZXJyZXI9d3d3LnBheXNjYWxlLmNvbQ%3d%3d; vid=AFBB0C1D800E44E5B0A61550956D10AF; vs_lift_ai=65-69; vs_intent=High; vs_conv_ai=70-74; is=72ccbf26-3843-40fb-be08-59fa9cf7952e; iv=451d9753-d5d8-4f5f-a6b9-13f4d0af29b0; IR_16772=1725954862184%7C0%7C1725954862184%7C%7C; OptanonConsent=isGpcEnabled=0&datestamp=Tue+Sep+10+2024+13%3A24%3A22+GMT%2B0530+(India+Standard+Time)&version=6.18.0&isIABGlobal=false&hosts=&landingPath=https%3A%2F%2Fwww.payscale.com%2Fresearch%2FAU%2FJob%3DData_Analyst%2FSalary&groups=C0005%3A1%2CC0004%3A1%2CC0003%3A1%2CC0002%3A1%2CC0001%3A1; _biz_nA=35; _uetsid=c15c27506f4911efb935df32c3f51073; _uetvid=d79f89f04fe411efa17c5786108784c5; _biz_pendingA=%5B%5D; _ga=GA1.2.2070721824.1722502975; _ga_ZTV32NLJDL=GS1.1.1725954803.7.1.1725954862.1.0.0; ai_session=Jw5sP|1725954803827|1725954863237.7',
    # 'priority': 'u=0, i',
    'referer': 'https://www.payscale.com/research/AU/Job=Data_Analyst/Salary',
    # 'sec-ch-ua': '"Chromium";v="128", "Not;A=Brand";v="24", "Google Chrome";v="128"',
    # 'sec-ch-ua-mobile': '?0',
    # 'sec-ch-ua-platform': '"Windows"',
    # 'sec-fetch-dest': 'document',
    # 'sec-fetch-mode': 'navigate',
    # 'sec-fetch-site': 'same-origin',
    # 'sec-fetch-user': '?1',
    # 'upgrade-insecure-requests': '0',
    'user-agent': ua.random,
}
```

We also import `random` and `time` for introducing delays between requests, which is a common practice to avoid being blocked.

```python
import random
import time
```

A simple loop demonstrates how to use these delays.

```python
for i in range(20):
    time.sleep(random.randint(1, 3))
```

Some code snippets are included to show how to make HTTP requests with custom headers and cookies, particularly for interacting with `payscale.com`. This involves setting up specific headers and cookies that mimic a browser's request.

```python
headers = {
    'sec-ch-ua': '"Chromium";v="128", "Not;A=Brand";v="24", "Google Chrome";v="128"',
    'Referer': 'https://www.payscale.com/',
    'sec-ch-ua-mobile': '?0',
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36',
    'sec-ch-ua-platform': '"Windows"',
}

response = requests.get(
    'https://cdn.cookielaw.org/consent/832d08fb-f25f-4eb2-86ed-d72dd85e17cd/b0bf077d-6f45-4bba-b13d-1eff3be13626/en-us.json',
    headers=headers,
)
```

The content of the response is printed.

```python
response.text
```

This section also demonstrates sending tracking data to Application Insights, likely for monitoring purposes.

```python
headers = {
    'accept': '*/*',
    'accept-language': 'en-US,en;q=0.9',
    'content-type': 'application/json',
    'origin': 'https://www.payscale.com',
    'priority': 'u=1, i',
    'referer': 'https://www.payscale.com/',
    'sdk-context': 'appId',
    'sec-ch-ua': '"Chromium";v="128", "Not;A=Brand";v="24", "Google Chrome";v="128"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'empty',
    'sec-fetch-mode': 'cors',
    'sec-fetch-site': 'cross-site',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36',
}

json_data = [
    {
        'time': '2024-09-10T09:55:02.138Z',
        'iKey': 'd1bff452-16c0-4f15-9744-223f27abe717',
        'name': 'Microsoft.ApplicationInsights.d1bff45216c04f159744223f27abe717.RemoteDependency',
        'tags': {
            'ai.session.id': 'ELFav',
            'ai.device.id': 'browser',
            'ai.device.type': 'Browser',
            'ai.internal.sdkVersion': 'javascript:1.0.21',
            'ai.user.id': 'W1S9K',
            'ai.operation.id': 'xFgRf',
            'ai.operation.name': '/research/AU/Job=Data_Analyst/Salary',
        },
        'data': {
            'baseType': 'RemoteDependencyData',
            'baseData': {
                'id': '|xFgRf.Ziu9l',
                'ver': 2,
                'name': 'GET /',
                'resultCode': '200',
                'duration': '00:00:00.334',
                'success': True,
                'data': 'GET https://ipv6.6sc.co/',
                'target': 'ipv6.6sc.co',
                'type': 'Ajax',
            },
        },
    },
    {
        'time': '2024-09-10T09:55:02.264Z',
        'iKey': 'd1bff452-16c0-4f15-9744-223f27abe717',
        'name': 'Microsoft.ApplicationInsights.d1bff45216c04f159744223f27abe717.RemoteDependency',
        'tags': {
            'ai.session.id': 'ELFav',
            'ai.device.id': 'browser',
            'ai.device.type': 'Browser',
            'ai.internal.sdkVersion': 'javascript:1.0.21',
            'ai.user.id': 'W1S9K',
            'ai.operation.id': 'xFgRf',
            'ai.operation.name': '/research/AU/Job=Data_Analyst/Salary',
        },
        'data': {
            'baseType': 'RemoteDependencyData',
            'baseData': {
                'id': '|xFgRf.WU+RR',
                'ver': 2,
                'name': 'GET /',
                'resultCode': '200',
                'duration': '00:00:00.460',
                'success': True,
                'data': 'GET //c.6sc.co/',
                'target': 'c.6sc.co',
                'type': 'Ajax',
            },
        },
    },
    {
        'time': '2024-09-10T09:55:02.320Z',
        'iKey': 'd1bff452-16c0-4f15-9744-223f27abe717',
        'name': 'Microsoft.ApplicationInsights.d1bff45216c04f159744223f27abe717.RemoteDependency',
        'tags': {
            'ai.session.id': 'ELFav',
            'ai.device.id': 'browser',
            'ai.device.type': 'Browser',
            'ai.internal.sdkVersion': 'javascript:1.0.21',
            'ai.user.id': 'W1S9K',
            'ai.operation.id': 'xFgRf',
            'ai.operation.name': '/research/AU/Job=Data_Analyst/Salary',
        },
        'data': {
            'baseType': 'RemoteDependencyData',
            'baseData': {
                'id': '|xFgRf.HGCeU',
                'ver': 2,
                'name': 'POST /wa/',
                'resultCode': '204',
                'duration': '00:00:00.260',
                'success': True,
                'data': 'POST https://px.ads.linkedin.com/wa/',
                'target': 'px.ads.linkedin.com',
                'type': 'Ajax',
            },
        },
    },
    {
        'time': '2024-09-10T09:55:02.644Z',
        'iKey': 'd1bff452-16c0-4f15-9744-223f27abe717',
        'name': 'Microsoft.ApplicationInsights.d1bff45216c04f159744223f27abe717.RemoteDependency',
        'tags': {
            'ai.session.id': 'ELFav',
            'ai.device.id': 'browser',
            'ai.device.type': 'Browser',
            'ai.internal.sdkVersion': 'javascript:1.0.21',
            'ai.user.id': 'W1S9K',
            'ai.operation.id': 'xFgRf',
            'ai.operation.name': '/research/AU/Job=Data_Analyst/Salary',
        },
        'data': {
            'baseType': 'RemoteDependencyData',
            'baseData': {
                'id': '|xFgRf.wRlPu',
                'ver': 2,
                'name': 'GET /v3/company/details',
                'resultCode': '200',
                'duration': '00:00:00.687',
                'success': True,
                'data': 'GET https://epsilon.6sense.com/v3/company/details',
                'target': 'epsilon.6sense.com',
                'type': 'Ajax',
            },
        },
    },
    {
        'time': '2024-09-10T09:55:02.726Z',
        'iKey': 'd1bff452-16c0-4f15-9744-223f27abe717',
        'name': 'Microsoft.ApplicationInsights.d1bff45216c04f159744223f27abe717.Pageview',
        'tags': {
            'ai.session.id': 'ELFav',
            'ai.device.id': 'browser',
            'ai.device.type': 'Browser',
            'ai.internal.sdkVersion': 'javascript:1.0.21',
            'ai.user.id': 'W1S9K',
            'ai.operation.id': 'xFgRf',
            'ai.operation.name': '/research/AU/Job=Data_Analyst/Salary',
        },
        'data': {
            'baseType': 'PageviewData',
            'baseData': {
                'ver': 2,
                'name': 'Data Analyst Salary in Australia in 2024 | PayScale',
                'url': 'https://www.payscale.com/research/AU/Job=Data_Analyst/Salary',
                'duration': '00:00:03.396',
                'id': 'xFgRf',
            },
        },
    },
    {
        'time': '2024-09-10T09:55:02.726Z',
        'iKey': 'd1bff452-16c0-4f15-9744-223f27abe717',
        'name': 'Microsoft.ApplicationInsights.d1bff45216c04f159744223f27abe717.PageviewPerformance',
        'tags': {
            'ai.session.id': 'ELFav',
            'ai.device.id': 'browser',
            'ai.device.type': 'Browser',
            'ai.internal.sdkVersion': 'javascript:1.0.21',
            'ai.user.id': 'W1S9K',
            'ai.operation.id': 'xFgRf',
            'ai.operation.name': '/research/AU/Job=Data_Analyst/Salary',
        },
        'data': {
            'baseType': 'PageviewPerformanceData',
            'baseData': {
                'ver': 2,
                'name': 'Data Analyst Salary in Australia in 2024 | PayScale',
                'url': 'https://www.payscale.com/research/AU/Job=Data_Analyst/Salary',
                'duration': '00:00:03.396',
                'perfTotal': '00:00:03.396',
                'networkConnect': '00:00:00.913',
                'sentRequest': '00:00:00.143',
                'receivedResponse': '00:00:00.010',
                'domProcessing': '00:00:02.330',
            },
        },
    },
]

response = requests.post('https://dc.services.visualstudio.com/v2/track', headers=headers, json=json_data)
```

The response from the tracking POST request is also displayed.

```python
response.text
```

```python
response.text
```

```python

```

A set of utility functions is defined to perform standard HTTP requests (GET, POST, PUT, DELETE) with error handling for common issues like HTTP errors and timeouts.

```python
import requests
from requests.exceptions import HTTPError, Timeout, RequestException

def perform_get_request(url, params=None, headers=None):
    try:
        response = requests.get(url, params=params, headers=headers)
        response.raise_for_status()  # Raise HTTPError for bad responses
        print("GET Request Success!")
        print("Response JSON:", response.json())
    except HTTPError as http_err:
        print(f'HTTP error occurred: {http_err}')
    except Timeout as timeout_err:
        print(f'Timeout error occurred: {timeout_err}')
    except RequestException as req_err:
        print(f'Request error occurred: {req_err}')

def perform_post_request(url, data=None, headers=None):
    try:
        response = requests.post(url, json=data, headers=headers)
        response.raise_for_status()
        print("POST Request Success!")
        print("Response JSON:", response.json())
    except HTTPError as http_err:
        print(f'HTTP error occurred: {http_err}')
    except Timeout as timeout_err:
        print(f'Timeout error occurred: {timeout_err}')
    except RequestException as req_err:
        print(f'Request error occurred: {req_err}')

def perform_put_request(url, data=None, headers=None):
    try:
        response = requests.put(url, json=data, headers=headers)
        response.raise_for_status()
        print("PUT Request Success!")
        print("Response JSON:", response.json())
    except HTTPError as http_err:
        print(f'HTTP error occurred: {http_err}')
    except Timeout as timeout_err:
        print(f'Timeout error occurred: {timeout_err}')
    except RequestException as req_err:
        print(f'Request error occurred: {req_err}')

def perform_delete_request(url, headers=None):
    try:
        response = requests.delete(url, headers=headers)
        response.raise_for_status()
        print("DELETE Request Success!")
    except HTTPError as http_err:
        print(f'HTTP error occurred: {http_err}')
    except Timeout as timeout_err:
        print(f'Timeout error occurred: {timeout_err}')
    except RequestException as req_err:
        print(f'Request error occurred: {req_err}')

def main():
    # URL for the example API
    base_url = 'https://jsonplaceholder.typicode.com/posts'

    # Perform GET request
    print("\nPerforming GET Request:")
    perform_get_request(base_url, params={'userId': 1})

    # Perform POST request
    print("\nPerforming POST Request:")
    post_data = {
        'title': 'foo',
        'body': 'bar',
        'userId': 1
    }
    perform_post_request(base_url, data=post_data)

    # Perform PUT request
    print("\nPerforming PUT Request:")
    put_data = {
        'id': 1,
        'title': 'foo',
        'body': 'bar',
        'userId': 1
    }
    perform_put_request(f'{base_url}/1', data=put_data)

    # Perform DELETE request
    print("\nPerforming DELETE Request:")
    perform_delete_request(f'{base_url}/1')

if __name__ == "__main__":
    main()
```

```python

```

The output of a previous request is displayed.

```python
response.text
```

A loop attempts to fetch a Payscale page multiple times with a dynamic user agent.

```python
headers = [{"User-Agent":f"Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"}]
for i in range(10):
  time.sleep(random.randint(1,5))
  response = requests.get('https://www.payscale.com/research/AU/Job=Data_Analyst/Salary',headers=headers[0])

  print(response.status_code)
```

The code then sets up cookies and headers for another request to Payscale, this time for a "Data Scientist" role.

```python
import requests

cookies = {
    'client-origin': 'non-eu',
    'optimizelyEndUserId': 'oeu1725958703272r0.23192703678478366',
    'cookieVersion': '3',
    '_gcl_au': '1.1.515685070.1725958705',
    '_gid': 'GA1.2.454703787.1725958705',
    '_biz_uid': 'db0870df853a45369a91c7b1a6892c56',
    '_mkto_trk': 'id:233-EVV-192&token:_mch-payscale.com-1725958705163-48124',
    '_clck': 'rkzb47%7C2%7Cfp2%7C0%7C1714',
    '_biz_flagsA': '%7B%22Version%22%3A1%2C%22ViewThrough%22%3A%221%22%2C%22XDomain%22%3A%221%22%2C%22Mkto%22%3A%221%22%7D',
    'vs_vid': 'yALkamrmzuQPJ',
    'vs_vfs': '1',
    'vs_sid': 'X1rvnz9zyFK8y',
    'IR_gbd': 'payscale.com',
    'jarLong': '8q1BTBXTTwg0Avl0MX%2bPSg%3d%3d%3bbGFzdHNlc3Npb25pZD0%3d%3bZW1haWw9%3bdj0zMUQ4Q0FDQjkzOTY0QUQ4OTJGM0MyN0UwMTAzODg2Mw%3d%3d',
    'clear-cookies': 'true',
    '_fbp': 'fb.1.1725958819495.554025569635906634',
    'vid': '31D8CACB93964AD892F3C27E01038863',
    'jarSession': 'pLfGHmHiOVKefmNr4%2fD8YQ%3d%3d%3bdXNlcmlkPQ%3d%3d%3bcHNwdjJhY3RfdGltZT0%3d%3bZW1haWx2ZXJpZmllZD0%3d%3bbGFzdGxvZ2luPQ%3d%3d%3bcHNwcmVmY2hrPXk%3d%3bc2lkPQ%3d%3d%3bYWNjZXB0LWNvb2tpZT0%3d%3bY21uZXc9dHJ1ZQ%3d%3d%3bYW5vbj0%3d%3bcHNwc2VvcmVmZXJyZXI9d3d3LnBheXNjYWxlLmNvbQ%3d%3d',
    'vs_intent': 'Low',
    'vs_conv_ai': '5-9',
    'vs_lift_ai': '80-84',
    'aws-waf-token': '4444e550-ec7c-4e94-b35c-526bf56fa7bf:AAoAk8lJWI0iAAAA:ODJn2Q2h52IjcxlZkidozHXvOMATU4UreWbRerMNSd5GKxjnUzCdOxQMtOAyGvEC+FSKhopHKfJMrnkZWN1jDBx62K8gQOy/origqBxStlKXk6CGFRgTbcQ4qR1H1V1Z6lBJcXH1nsWEvF6A2emR3J8fAPHj3whvCc6klxWB52WNiSeb4GjcRHZoesd2p+LCv15Z87kvMBBXA15m2To++npT+AbbWb9LpkNgXn75E72XJFzCTBffEiA=',
    'ai_user': 'OgI5/|2024-09-10T10:33:11.858Z',
    'isLoggedIn': 'false',
    'hasReport': 'false',
    '_an_uid': '4310700735673372716',
    '_gd_visitor': '42a4985c-ae64-4ddd-8ea6-a1f0e7c98621',
    '_gd_session': '713db1f2-c3e2-487f-8333-ee7e995e6fab',
    '__gads': 'ID=999ec207d42040c8:T=1725958706:RT=1725964393:S=ALNI_MaGiWPES8wwq1wCcHT6LtfHBk9tIQ',
    '__gpi': 'UID=00000ef78edb1a6e:T=1725958706:RT=1725964393:S=ALNI_MYpWySdpQG2e84mfQjef15I2UoXVA',
    '__eoi': 'ID=351b182b88c699a6:T=1725958706:RT=1725964393:S=AA-AfjYCpvymI19OXvfGx2yaROo9',
    '__AntiXsrfToken': '6b18d797aa3c4bb9b43c1d72af3ad66a',
    'is': 'c18e456b-dfd6-4111-8ae2-673e5914afea',
    'iv': '2c30cafe-23c1-4c57-bc37-bb23ffaa2d25',
    'IR_16772': '1725964468165%7C0%7C1725964468165%7C%7C',
    'OptanonConsent': 'isGpcEnabled=0&datestamp=Tue+Sep+10+2024+16%3A04%3A28+GMT%2B0530+(India+Standard+Time)&version=6.18.0&isIABGlobal=false&hosts=&landingPath=https%3A%2F%2Fwww.payscale.com%2Fresearch%2FAU%2FJob%3DData_Scientist%2FSalary&groups=C0005%3A1%2CC0004%3A1%2CC0003%3A1%2CC0002%3A1%2CC0001%3A1',
    '_biz_nA': '25',
    '_uetsid': 'd6a7a4906f5211efb6218b87141c767f',
    '_uetvid': 'd6a7ee606f5211efaa92b79bbede8db8',
    '_biz_pendingA': '%5B%5D',
    '_ga': 'GA1.2.2021216086.1725958705',
    '_clsk': 'd6cvh3%7C1725964469024%7C27%7C1%7Cw.clarity.ms%2Fcollect',
    '_ga_ZTV32NLJDL': 'GS1.1.1725964392.2.1.1725964472.49.0.0',
    'ai_session': 'ELFav|1725958148041|1725964719829.2',
}

headers = {
    'accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.7',
    'accept-language': 'en-US,en;q=0.9',
    'cache-control': 'max-age=0',
    # 'cookie': 'client-origin=non-eu; optimizelyEndUserId=oeu1725958703272r0.23192703678478366; cookieVersion=3; _gcl_au=1.1.515685070.1725958705; _gid=GA1.2.454703787.1725958705; _biz_uid=db0870df853a45369a91c7b1a6892c56; _mkto_trk=id:233-EVV-192&token:_mch-payscale.com-1725958705163-48124; _clck=rkzb47%7C2%7Cfp2%7C0%7C1714; _biz_flagsA=%7B%22Version%22%3A1%2C%22ViewThrough%22%3A%221%22%2C%22XDomain%22%3A%221%22%2C%22Mkto%22%3A%221%22%7D; vs_vid=yALkamrmzuQPJ; vs_vfs=1; vs_sid=X1rvnz9zyFK8y; IR_gbd=payscale.com; jarLong=8q1BTBXTTwg0Avl0MX%2bPSg%3d%3d%3bbGFzdHNlc3Npb25pZD0%3d%3bZW1haWw9%3bdj0zMUQ4Q0FDQjkzOTY0QUQ4OTJGM0MyN0UwMTAzODg2Mw%3d%3d; clear-cookies=true; _fbp=fb.1.1725958819495.554025569635906634; vid=31D8CACB93964AD892F3C27E01038863; jarSession=pLfGHmHiOVKefmNr4%2fD8YQ%3d%3d%3bdXNlcmlkPQ%3d%3d%3bcHNwdjJhY3RfdGltZT0%3d%3bZW1haWx2ZXJpZmllZD0%3d%3bbGFzdGxvZ2luPQ%3d%3d%3bcHNwcmVmY2hrPXk%3d%3bc2lkPQ%3d%3d%3bYWNjZXB0LWNvb2tpZT0%3d%3bY21uZXc9dHJ1ZQ%3d%3d%3bYW5vbj0%3d%3bcHNwc2VvcmVmZXJyZXI9d3d3LnBheXNjYWxlLmNvbQ%3d%3d; vs_intent=Low; vs_conv_ai=5-9; vs_lift_ai=80-84; aws-waf-token=4444e550-ec7c-4e94-b35c-526bf56fa7bf:AAoAk8lJWI0iAAAA:ODJn2Q2h52IjcxlZkidozHXvOMATU4UreWbRerMNSd5GKxjnUzCdOxQMtOAyGvEC+FSKhopHKfJMrnkZWN1jDBx62K8gQOy/origqBxStlKXk6CGFRgTbcQ4qR1H1V1Z6lBJcXH1nsWEvF6A2emR3J8fAPHj3whvCc6klxWB52WNiSeb4GjcRHZoesd2p+LCv15Z87kvMBBXA15m2To++npT+AbbWb9LpkNgXn75E72XJFzCTBffEiA=; ai_user=OgI5/|2024-09-10T10:33:11.858Z; isLoggedIn=false; hasReport=false; _an_uid=4310700735673372716; _gd_visitor=42a4985c-ae64-4ddd-8ea6-a1f0e7c98621; _gd_session=713db1f2-c3e2-487f-8333-ee7e995e6fab; __gads=ID=999ec207d42040c8:T=1725958706:RT=1725964393:S=ALNI_MaGiWPES8wwq1wCcHT6LtfHBk9tIQ; __gpi=UID=00000ef78edb1a6e:T=1725958706:RT=1725964393:S=ALNI_MYpWySdpQG2e84mfQjef15I2UoXVA; __eoi=ID=351b182b88c699a6:T=1725958706:RT=1725964393:S=AA-AfjYCpvymI19OXvfGx2yaROo9; __AntiXsrfToken=6b18d797aa3c4bb9b43c1d72af3ad66a; is=c18e456b-dfd6-4111-8ae2-673e5914afea; iv=2c30cafe-23c1-4c57-bc37-bb23ffaa2d25; IR_16772=1725964468165%7C0%7C1725964468165%7C%7C; OptanonConsent=isGpcEnabled=0&datestamp=Tue+Sep+10+2024+16%3A04%3A28+GMT%2B0530+(India+Standard+Time)&version=6.18.0&isIABGlobal=false&hosts=&landingPath=https%3A%2F%2Fwww.payscale.com%2Fresearch%2FAU%2FJob%3DData_Scientist%2FSalary&groups=C0005%3A1%2CC0004%3A1%2CC0003%3A1%2CC0002%3A1%2CC0001%3A1; _biz_nA=25; _uetsid=d6a7a4906f5211efb6218b87141c767f; _uetvid=d6a7ee606f5211efaa92b79bbede8db8; _biz_pendingA=%5B%5D; _ga=GA1.2.2021216086.1725958705; _clsk=d6cvh3%7C1725964469024%7C27%7C1%7Cw.clarity.ms%2Fcollect; _ga_ZTV32NLJDL=GS1.1.1725964392.2.1.1725964472.49.0.0; ai_session=ELFav|1725958148041|1725964719829.2',
    'priority': 'u=0, i',
    'sec-ch-ua': '"Chromium";v="128", "Not;A=Brand";v="24", "Google Chrome";v="128"',
    'sec-ch-ua-mobile': '?0',
    'sec-ch-ua-platform': '"Windows"',
    'sec-fetch-dest': 'document',
    'sec-fetch-mode': 'navigate',
    'sec-fetch-site': 'same-origin',
    'sec-fetch-user': '?1',
    'upgrade-insecure-requests': '1',
    'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36',
}

response = requests.get('https://www.payscale.com/research/AU/Job=Data_Scientist/Salary', cookies=cookies, headers=headers)
```

The response object and its content are then inspected.

```python
response
```

```python
response = requests.get('https://www.payscale.com/research/AU/Job=Data_Analyst/Salary', cookies=cookies, headers=headers)
```

```python
response.text
```

The cookies from the response are also examined.

```python
response.cookies
```

The `payscale_harvest_code` function is defined to parse Payscale HTML content and extract relevant salary information. It handles potential errors by returning `None` values if extraction fails.

```python
async def payscale_harvest_code(response_text, id):
        source = 'payscale'
        try:
            soup = BeautifulSoup(response_text,'lxml')
            res_url = response.url
            # Data collect From the Site
            title_ob = soup.find('h1',class_="rc-sub-nav__title").text.replace('Average','').split('Salary in')
            title = title_ob[0].strip()
            locations = title_ob[1].strip()
            salary_ob = soup.find('div',class_="paycharts__percentile--text")
            year_month = salary_ob.find(class_='Dropdown-placeholder').text.strip('/ ')
            salary_details = re.findall('(\w+)?(.?)(\d+)',salary_ob.text.replace(',',''))[0]

            update_ob = soup.find('div',class_="paycharts__footer").text.split('(')
            update = re.search(r'(\w+ \d+ \d+)',update_ob[1]).group(1)
            salary_count = re.findall('\d+',update_ob[0].replace(',',''))[0]

            low_salary = re.findall(r'\d+k',soup.find('div',class_="percentile-chart__low").text.replace(',',''))[0]
            high_salary = re.findall(r'\d+k',soup.find('div',class_="percentile-chart__high").text.replace(',',''))[0]

            crc_code = salary_details[0]
            symbol = salary_details[1]
            avg_salary = salary_details[2]

            return {'title':title,'location':locations,'crc_code':crc_code,'symbol':symbol,'avg_salary':avg_salary,'month_year':year_month,'low_salary':low_salary,'high_salary':high_salary,'id':id,'salary_count':salary_count,'source':source,'res_url':res_url}
        except:
            return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'month_year':None,'low_salary':None,'high_salary':None,'id':id,'salary_count':None,'source':source,'res_url':None}
```

#### Talent

The `talent_page_harvest` function is designed to scrape salary data from `talent.com`. It constructs URLs based on role, city, and country, and then parses the HTML to extract salary details.

```python
await country_codes_fun('india')
```

```python
async def talent_page_harvest(session,input,id):
    if '//' not in input:
      role, city , country = input
      locaio_dec = city.lower().replace(' ', '+').replace(',','').strip()
      role_dec = role.lower().replace(' ', '+').replace(',','').strip()
      country_codes = await country_codes_fun(country)
      if 'US'==country_codes:
        country_codes = 'www'
        url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}&location={locaio_dec}"

      url = f"https://{country_codes.lower()}.talent.com/salary?job={role_dec}"
    else:
      url = input

    if url not in avoid_duplicata_url:
        # avoid_duplicata_url.append(url)
        main_headers = {"authority": "www.talent.com",
                        "method": "GET",
                        "User-Agent":'Mozilla/5.0 (Windows NT 10.0; WOW64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/109.0.0.0 Safari/537.36'}
        source = 'talent'
        try:
            async with session.get(url,headers = main_headers) as response:
              # res = requests.get(url,headers = main_headers)
              soup = BeautifulSoup(await response.text(),'lxml')
              res_url = response.url
              # return soup
              # Data collect From the Site
              title_ob = soup.find('h1','c-section__header-title').text.strip(' \n')
              title = re.split(': Average| Average',title_ob,flags=re.IGNORECASE)[0].strip()

              try:locations = re.split('salary in the|salary in|salary',str(title_ob.lower().split('average')[1]))[1].strip().split(',')[0]
              except:locations = None

              salary_details = re.findall('(.?)(\d+)(\w+)',re.sub(r'[ \/\n,]', '', soup.find('div',class_="l-card__mainNumber").text))[0]

              avg_salary = salary_details[1]
              symbol = salary_details[0]
              month_year = salary_details[-1]



              try:
                  low_salary = soup.find('div',class_="l-card__stats--lowLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
                  low_salary = re.sub(r'[^\d.]', '', low_salary)
              except:low_salary = None
              try:
                  high_salary = soup.find('div',class_="l-card__stats--highLabel").find('div',class_="c-card--stats-graph-text timeBased").text.strip()
                  high_salary = re.sub(r'[^\d.]', '', high_salary)
              except:high_salary = None
              try:salay_count = re.findall('\d+',soup.find('div',class_="c-card__stats-based").text)[0]
              except:salay_count = None

              dict_result = {'title':title,'location':locations,'symbol':symbol,'avg_salary':avg_salary,'month_year':month_year,'low_salary':low_salary,'high_salary':high_salary,'id':id,'salary_count':salay_count,'source':source,'res_url':res_url}
              return dict_result
        except:
          return {'title':None,'location':None,'symbol':None,'avg_salary':None,'month_year':None,'low_salary':None,'high_salary':None,'id':id,'salary_count':None,'source':source,'res_url':None}

# session = aiohttp.ClientSession()
# result = await talent_page_harvest(session,'https://za.talent.com/salary?job=software+development+engineer',0)
```

```python
# result
```

#### Salary Explorer

The `salary_explorer` function scrapes data from `salaryexplorer.com`. It extracts job title, location, salary range, and currency information.

```python
async def salary_explorer(session,url,id):
    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'salary explorer'
        async with session.get(url, headers=header) as response:
            status = response.status
            try:
                res_url = response.url
                # html = await response.text()
                soup = BeautifulSoup(html, 'lxml')
                heading = soup.find('h1').text
                job, country_year = re.split('Average Salary in|Average Salaries in',heading.strip())
                country_year_parts = country_year.strip().split()
                year = country_year_parts.pop()
                country = ' '.join(country_year_parts)

                sal_block = soup.find('div', class_="salaryblock floatedsalary shadow-light")
                sal_term = sal_block.find('div', style="font-size:.8rem;margin-bottom:2px").b.text
                sal_term = sal_term.split()[1]
                if sal_term.endswith('ly'):
                    sal_term = sal_term[:-2]
                mth_salary = sal_block.find('div', style="font-size:2.2rem").span.text
                sal_code = sal_block.find('div', style="font-size:2.2rem").find('span', style="color:#1da1f2").text
                low_sal = sal_block.find('span', class_="lowest").b.text
                high_sal = sal_block.find('span', class_="highest").b.text

                return {'title':job,'location':country,'year':year,'month_year':sal_term,'crc_code':sal_code,'avg_salary':mth_salary,'low_salary':low_sal,'high_salary':high_sal,'id':id,'source':source,'res_url':res_url}
            except:
                return {'title':None,'location':None,'year':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

# result = await salary_explorer(session,'https://www.salaryexplorer.com/average-salary-wage-comparison-sydney-software-engineer-t87j836',0)
```

```python
# result
```

#### Salary Expert

The `salary_expert` function scrapes data from `salaryexpert.com`. It handles cases where the input is a direct URL or needs to be constructed from role, city, and country. It extracts detailed salary information including base salary, hourly rates, bonuses, and salary ranges.

```python
async def salary_expert(session,input,country, id):
        if 'http' in input:
            url = input
            city = country
        else:
            role, city, country = input
            role = role.strip().replace(' ', '-').lower()
            city_str = city.strip().replace(' ', '-').lower().replace(',','')
            url = f'https://www.salaryexpert.com/salary/job/{role}/{city_str}'

        if url not in avoid_duplicata_url:
            avoid_duplicata_url.append(url)
            usr_agnt = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
            source = 'salary expert'
            async with session.get(url, headers=usr_agnt) as response:
                res_url = response.url
                status = response.status
                try:
                    soup = BeautifulSoup(await response.text(), 'lxml')
                    link_column = soup.find('div', class_="breadcrumbs")
                    key_find = link_column.find_all('li')

                    data = [i.a['href'] if i.a else i.text.strip() for i in key_find if i.text.strip().lower() in city.lower() or city.lower() in i.text.strip().lower()]
                    if 'http' in data[0]:
                        url = data[0]
                        async with session.get(url, headers=usr_agnt) as response:
                            soup = BeautifulSoup(await response.text(), 'lxml')

                    else:
                        soup = soup

                    loc_city = link_column.find_all('li')[-1].text.strip()
                    section = soup.find('div', class_="card overview-card")
                    date_updated = link_column.find('span', string=lambda t: t and "Last Updated" in t).text
                    date_updated = date_updated.split(':')[1].strip()
                    title = section.find('div', class_="card-header").h1.text
                    divider = section.find('div', class_="base").h2.text
                    base_salary = divider.strip().replace(',','')

                    currency_code = re.search(r'\(\w+\)', base_salary).group().strip('()')
                    sal_symbol = re.match(r'^\D', base_salary).group()
                    avg_sal_amt = re.sub(r'[^\d.]', '', base_salary)
                    time_period = re.search(r'/(\w+)', base_salary).group(1)

                    hour_card = section.find('div', class_="hourly").h3#.text.strip()
                    hr_salary = hour_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                    hr_salary = re.sub(r'[^\d.]', '', hr_salary)
                    hr_time = hour_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                    bonus_card = section.find('div', class_="bonus").h3
                    bonus_salary = bonus_card.find('span', class_="currency-symbol").previous_sibling.text.strip()
                    bonus_salary = re.sub(r'[^\d.]', '', bonus_salary)
                    bonus_time = bonus_card.find('span', class_="currency-symbol").next_sibling.text.strip('/')

                    range_sal = section.find('div', class_="chart-container")["data-avgjson"].strip('[]')
                    range_sal = eval(range_sal)
                    entry_sal = range_sal['Entry']
                    senior_sal = range_sal['Senior']

                    return {'title':title,'location':loc_city,'update':date_updated,'month_year':time_period,'crc_code':currency_code,'avg_salary':avg_sal_amt,'low_salary':entry_sal,'high_salary':senior_sal,'id':id,'source':source,'res_url':res_url}
                except:
                    return {'title':None,'location':None,'update':None,'month_year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None}

# result = await salary_expert(session,'https://www.salaryexpert.com/salary/job/software-developer/india','india',0)
```

```python
# result
```

#### Salary.com

The `salary_com` function scrapes data from `salary.com`. It extracts job title, location, average salary, and salary ranges.

```python
async def salary_com(session,url,id):

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        sal_dict = dict()
        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'salary.com'
        id = id
        try:
            async with session.get(url, headers=header) as response:
                status = response.status
                res_url = response.url
                if status == 200:
                  soup = BeautifulSoup(await response.text(), 'lxml')
                  title = soup.find('h1').text.split('Salary in')[0].strip()
                  location = soup.h1.find('span', id="header_location").text.strip()
                  avg_sal = soup.find('div', class_="sa-salaryrange-bar-value").text.strip().replace(',','')
                  salary_detail = soup.find('div', class_="padding-left15 padding-right5").text.replace('\n','').replace(',','')

                  try: crc_code = re.findall(r'\Salary(\w+)?(.?)(\d+)', salary_detail)[0][0]
                  except: crc_code = None
                  try: symbol = re.findall(r'\Salary(\w+)?(.?)(\d+)', salary_detail)[0][1]
                  except: symbol = None

                  avg_salary = re.findall(r'(\d+)', avg_sal)[0]
                  low_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-min").text.strip())
                  high_salary = re.sub(r'[^\d.]', '', soup.find('div', class_="sa-salaryrange-max").text.strip())

                  month_year = 'year'

                  return {'title':title,'location':location,'crc_code':crc_code,'symbol':symbol,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url,'month_year':month_year}
                else:
                  return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':res_url,'month_year':None}
        except:
            return {'title':None,'location':None,'crc_code':None,'symbol':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None,'month_year':None}


# result = await salary_com(session,'https://www.salary.com/research/in-salary/benchmark/software-engineer-i-salary/in',0)
```

```python
# result
```

#### Economic Research Institute

The `erieri` function scrapes data from `erieri.com`. It handles different URL formats and extracts comprehensive salary details, including annual salary, currency, update date, and salary ranges.

```python
async def erieri(session,input, country,id):
        sal_dict = dict()
        city_map_check = False
        if '//' in input:
            url = input
            city = country
        else:
            city_map_check = True
            role, city = input
            role = role.replace(' ', '-').lower()
            if city == country:
                city_str = ''
            else:
                city_str = city.replace(' ', '-').lower().split(',')[0].strip()
            country = country.strip().replace(' ', '-').lower()

            url = f'https://www.erieri.com/salary/job/{role}/{country}/{city_str}'

        header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}
        source = 'erieri'

        if url not in avoid_duplicata_url:
            avoid_duplicata_url.append(url)
            async with session.get(url, headers=header) as response:
                status = response.status
                res_url = response.url
                sal_dict['id'] = id
                sal_dict['status'] = status
                try:
                    soup = BeautifulSoup(await response.text(), 'lxml')
                    if city_map_check:
                        section = soup.find('div', class_="row non-mobile")
                        path_section = section.find('div', class_="col-md-12")
                        key_find = section.find_all('li')
                        data = [i.a['href'] if i.a else i.text.strip(' \n>') for i in key_find if i.text.strip(' \n>').lower() in city.lower() or city.lower() in i.text.strip(' \n>').lower()]
                        if data:
                            if 'http' in data[0]:
                                url = data[0]
                                async with session.get(url, headers=header) as response:
                                    soup = BeautifulSoup(await response.text(), 'lxml')

                            else:
                                soup = soup
                        else:
                            soup = soup
                    section = soup.find('div', class_="row non-mobile")
                    h1_tag = soup.find('h1')
                    title = h1_tag.find('span', class_="job-title").get_text(strip=True)
                    if title.endswith('Salary'):
                        title = title.replace('Salary', '').strip()
                    [h.extract() for h in h1_tag.find_all('span')]
                    locate = h1_tag.get_text(strip=True).lstrip('in ')
                    # locate = soup.h1.find('div', class_="job-location").text.strip()
                    sal_panel = soup.find('div', class_="average-pay-panel")
                    sal_part = sal_panel.find('div', class_="aln-ctr annual-salary-label")
                    avg_sal_part = sal_part.h2.text.strip()
                    crc_code = ''.join(re.findall(r'[A-Z]+', avg_sal_part))
                    symbol = ''.join(regex.findall(r'\p{Sc}', avg_sal_part))

                    salary_details_desc = soup.find('div', class_="aln-lt").text.replace('\n', '').replace(',', '').strip()

                    month_year = re.findall(f'\w+\d+ a (\w+)',salary_details_desc,re.IGNORECASE)[0]

                    avg_salary = re.sub(r'[^\d.]', '', avg_sal_part)
                    update = section.find('div', class_="col-md-4").text.split(':')[1].strip()
                    sal_recap = soup.find('div', id="salaryRecapPanel").p.text
                    content = re.findall(r'is between\s*(.*?)\s*\.', sal_recap, re.DOTALL)
                    cleaned_text_list = [re.sub(r'[^\w.]', '', text) for text in content]
                    low_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[0])
                    high_salary = re.sub(r'[A-Z]', '', cleaned_text_list[0].split('and')[1])
                    return {'title':title,'location':locate,'crc_code':crc_code,'symbol':symbol,'month_year':month_year,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'update':update,'source':source,'res_url':res_url}
                except:
                    return {'title':None,'location':None,'crc_code':None,'symbol':None,'month_year':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'update':None,'source':source,'res_url':None}


# session = aiohttp.ClientSession()
# result = await erieri(session,'https://www.erieri.com/salary/job/it-software-engineer/malaysia','Australia',1)
```

```python
# result
```

#### WorldSalaries.com

The `world_salaries` function scrapes data from `worldsalaries.com`. It extracts job title, year, currency code, salary range, and other related information.

```python
async def world_salaries(session,input,id):
    if 'http' in input:
        url = input
    else:
      role, city , country = input
      role = role.strip().replace(' ', '-').lower()
      country = country.replace(' ', '-').lower()
      url = f'https://worldsalaries.com/average-{role}-salary-in-{country}/'
    source = 'worldsalaries'
    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36'}

    if url not in avoid_duplicata_url:
        avoid_duplicata_url.append(url)
        async with session.get(url, headers=header) as response:
            status = response.status
            res_url = response.url
            sal_dict = dict()
            sal_dict['id'] = id
            sal_dict['status']= status
            if status == 200:
                soup = BeautifulSoup(await response.text(), 'lxml')
                section = soup.find('div', class_="salary-summary box px-5").find_all('div', class_="columns mb-0")
                h1_find = soup.find('h1').text.strip()
                title = h1_find.split('Salary in')[0].strip()
                year = re.search(r'\b\d{4}\b', h1_find).group()
                avg_salary = section[0].find_all('span')[1].text.strip().replace(',','').split()[0]
                low_salary = section[1].find_all('span')[1].text.strip().replace(',','').split()[0]
                high_salary = section[2].find_all('span')[1].text.strip().replace(',','').split()[0]
                crc_code = section[2].find_all('span')[1].text.strip().replace(',','').split()[1]

                month_year = 'year'

                return {'title':title,'year':year,'crc_code':crc_code,'avg_salary':avg_salary,'low_salary':low_salary,'high_salary':high_salary,'id':id,'source':source,'res_url':res_url,'month_year':month_year}
            else:
                return {'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':id,'source':source,'res_url':None,'month_year':None}

# session = aiohttp.ClientSession()
# result1 = await world_salaries(session,'https://worldsalaries.com/average-data-quality-analyst-salary-in-united-states/',0)
```

```python
# result1
```

### Bing Search

This section details how to use Bing search to find relevant salary data and then process the search results.

```python
from types import NoneType
headers = {'user-agent':'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/127.0.0.0 Safari/537.36'}

async def operation_harvest_code(soup, id):
    try:
        datas = []
        source = None
        for i in soup.find("ol", id="b_results").find_all("li"):
            try:
                title = i.find("h2").find("a").text
                titel_url = i.find("a", class_="tilk").get("href")
            except:
                title = titel_url = None
            try:
                source = i.find("div", class_="tptt").text
            except:
                source = None
            try:
                desc = i.find("div", class_="b_caption").text.strip()
            except:
                desc = None

            if title != None:
                datas.append((title, titel_url, desc, source, id))

    except:
        datas = [(None, None, None, None, id)]
    return datas

collect_bing_search_url = []
async def bing_search_func(id , role, location, country ,source , conditions):

    query_text = f"'{role} in {location},{country}' {' OR '.join(f'site:{i}.com' for i in source)}"
    # return query_text
    query = urllib.parse.quote(query_text)
    url = f"https://www.bing.com/search?q={query}"

    collect_bing_search_url.append(url)

    res = requests.get(url,headers = headers)
    soup = BeautifulSoup(res.text, 'html.parser')

    return await operation_harvest_code(soup,id)

async def validate_page(role_data):

    conditions = role_data['keyword']
    rolse_names = role_data['job_role']

    conditions_check = f"""{conditions}"""
    contions_case = conditions_check.replace("OR",",").replace("AND",",").replace("NOT",",")
    rolse_names = eval(contions_case)
    id , role, location, country ,source , conditions = role_data['id'] , role_data['job_role'] , role_data['location'] , role_data['country'] , role_data['source'] , role_data['keyword']
    split_source =[source[i:i + 1] for i in range(0, len(source), 1)]

    result_list = []
    for i in split_source:
        results = await bing_search_func(id , role, location, country ,i , conditions)
        result_list.extend(results)

    listofroles = []
    for i in rolse_names[0][0]:
      for j in rolse_names[0][1]:
        listofroles.append(f"{i.strip()} {j.strip()}")


    source = ['payscale','salary','salaryexplorer','erieri','worldsalaries','salary.com','talent']

    matches_result = []
    for role in listofroles:
      for result in result_list:
        if role.lower() in str(result[0]).lower(): # Match Case
          if any(role_key.lower() in role.lower() for role_key in rolse_names[-1])==False: # Not Match Case
            if any(domain in result[1].lower().replace(' ','') for domain in source):
              matches_result.append(result+(role,))

    return [(*matc, country.strip()) for matc in matches_result]
```

### Compile

This section seems to categorize the implemented scraping functions based on their searchability (whether they can directly search for roles or require a URL).

```python
# Searchable functions
# 1. talent_page_harvest , salary_expert , erieri , world_salaries
#Un Searchable functions
# 2. payscale_harvest_code , salary_explorer , salary_com
```

## Data Processing and Integration

This part of the notebook focuses on reading input data from an Excel file, processing it, and integrating the scraped results.

### Data Loading and Preprocessing

We start by loading data from an Excel file into a Pandas DataFrame.

```python
input_df = pd.read_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/Software Development Engineer (1).xlsx')
input_df['id'] = input_df.index
```

The initial DataFrame is displayed.

```python
input_df
```

```python
# input_df = input_df.sample(frac=1).reset_index(drop=True)
```

The DataFrame is filtered to include only entries where the 'Location' contains 'bengaluru'.

```python
input_df = input_df[input_df['Location'].str.lower().str.contains('bengaluru')]
```

A subset of this filtered DataFrame (`test_input_df`) is created for further processing.

```python
test_input_df = input_df[0:]
```

A helper function `remove_words` is defined to clean up location strings by removing common extraneous words.

```python
def remove_words(text):
    words_to_remove = ['greater', 'area']
    pattern = r'\b(?:' + '|'.join(re.escape(word) for word in words_to_remove) + r')\b'
    text = re.sub(pattern, '', text, flags=re.IGNORECASE)
    # Remove any extra spaces left after removing words
    text = re.sub(r'\s+', ' ', text).strip()
    return text
```

The `remove_words` function is applied to the 'Location' column.

```python
test_input_df['Location'] = test_input_df['Location'].progress_apply(lambda x: remove_words(x))
```

The 'Location' column is further cleaned by splitting and taking the first part, assuming it's the primary location name.

```python
test_input_df['Location'] = test_input_df['Location'].apply(lambda x: x.split(',')[0].strip())
```

A new DataFrame `test_input_df_bing` is created by copying `test_input_df` and adding a 'source' column for Bing search. It also explodes the 'source' column to create separate rows for each source.

```python
test_input_df_bing = test_input_df.copy()
test_input_df_bing['source'] = [['payscale','salary','salaryexplorer']] * len(test_input_df_bing)
test_input_df_bing = test_input_df_bing.explode('source')
```

The head of `test_input_df_bing` is displayed.

```python
test_input_df_bing.head()
```

The relevant columns from `test_input_df` are extracted into a list.

```python
input_details_list = test_input_df[['id','Job Role' ,	'Location',	'Country']].values.tolist()
```

The first item in `input_details_list` is shown.

```python
input_details_list[0]
```

### Data Harvesting Workflow

This section orchestrates the data harvesting process.

First, it defines `avoid_duplicata_url` to prevent duplicate URL processing.

```python
avoid_duplicata_url = []
```

The `gather_results` function asynchronously calls the scraping functions for each input detail, collects the results, and returns them.

```python
async def gather_results(data_list):
  async with aiohttp.ClientSession() as session:
    tasks = []
    for inp_ob in input_details_list:
      # tasks.append(payscale_harvest_code(session, data[0], data[1]))
      role_data = tuple(i.strip() for i in (inp_ob[1],inp_ob[2],inp_ob[3]))
      tasks.append(talent_page_harvest(session, role_data, inp_ob[0]))
      tasks.append(salary_expert(session, role_data,inp_ob[3],inp_ob[0]))
      # tasks.append(salary_com(session, data[0], data[1],data[2]))
      tasks.append(erieri(session, role_data[:-1],inp_ob[3],inp_ob[0]))
      # tasks.append(salary_explorer(session, data[0], data[1],data[2]))
      tasks.append(world_salaries(session, role_data, inp_ob[0]))
      # Append the coroutine itself, not the result of calling it
    results = [await task for task in tqdm(tasks)]  # Await each coroutine in the list
  return results
result = await gather_results(input_details_list)
```

The normalized JSON results are converted into a Pandas DataFrame.

```python
get_from_source = pd.json_normalize(result)
```

The columns of the resulting DataFrame are displayed.

```python
get_from_source.columns
```

The DataFrame is filtered to keep only rows where 'avg_salary' is not null, and a 'type' column is added.

```python
#from source found
from_soufound = get_from_source[get_from_source['avg_salary'].notna()]
from_soufound['type'] = 'from_source'
```

Rows where 'avg_salary' is null are identified, merged with the original test data, and prepared for potential Bing search.

```python
# not_get_souserch =
from_sounot = get_from_source[get_from_source['avg_salary'].isna()][['id', 'source']]
from_sounot_df = pd.merge(from_sounot,test_input_df,on='id',how='left')
```

The head of `from_sounot_df` is displayed.

```python
from_sounot_df.head()
```

The DataFrames containing successfully scraped data and data requiring further search are combined and sorted by 'id'.

```python
ready_to_bing_df = pd.concat([from_sounot_df,test_input_df_bing]).sort_values('id')
```

The head of `ready_to_bing_df` is shown.

```python
ready_to_bing_df.head()
```

The `ready_to_bing_df` is grouped by 'id' to prepare query parts for Bing search.

```python
query_part = ready_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':[i for i in x['source'].to_list() if i is not None],'keyword':x['Keyword'].values[0],'id':x['id'].values[0]}).to_list()
```

The first query part is displayed.

```python
query_part[0]
```

The `bing_validations_func` orchestrates the Bing search process. It cleans URLs, calls the `validate_page` function (which in turn uses `bing_search_func`), and then processes the results to fetch data from various sources using the harvested URLs.

```python
async def bing_url_clean(url):
  try:mke_url = url.split('#')[0].strip()
  except:mke_url = url
  return mke_url

async def bing_validations_func(query_part):
  collect_result_bing_m = []
  for quer_bing in tqdm(query_part):
    result = await validate_page(quer_bing)
    collect_result_bing_m.extend(result)



  # validations bing result avoiding duplicate roles
  test_set = []
  collect_result_bing = []

  # for i in collect_result_bing_m:
  #   data = ''.join(str(i) for i in (i[-4:])).lower().strip().replace(' ','')
  #   # if data not in test_set:
  #   if any(loc.lower().strip() in ' '.join(str(x) for x in i[:3] if x is not None).lower().strip() for loc in i[-1].split(',')):
  #       test_set.append(data)
  #       collect_result_bing.append(i)

  collect_url = [(await bing_url_clean(i[1]),i[-3],i[-1]) for i in collect_result_bing_m]

  payscale_task = []
  task = []
  session = aiohttp.ClientSession()
  for i in collect_url:
    url = i[0]
    id = i[1]
    country = i[2]

    if 'payscale' in str(url):
      payscale_task.append(url)
    elif 'salaryexpert' in str(url):
      task.append(salary_expert(session, url,country, id))
    elif 'erieri' in str(url):
      task.append(erieri(session, url,country, id))
    elif 'worldsalaries' in str(url):
      task.append(world_salaries(session, url, id))
    elif ('salary' in str(url)) and ('salaryexplorer' not in str(url)):
      task.append(salary_com(session, url, id))
    elif 'talent' in str(url):
      task.append(talent_page_harvest(session, url, id))
    elif 'salaryexplorer' in str(url):
      task.append(salary_explorer(session, url,id))
    else:
      pass

  final_bing_get_source = []
  for i in tqdm(task):
    final_bing_get_source.append(await i)


  return collect_result_bing_m,collect_url,final_bing_get_source
```

The Bing search process is executed.

```python
collect_result_bing,collect_url,final_bing_get_source = await bing_validations_func(query_part)
```

The results from the Bing search are displayed.

```python
collect_result_bing
```

The number of collected URLs is shown.

```python
len(collect_url)
```

The results from the Bing search are normalized into a DataFrame, and a 'collect_url' column is added.

```python
b_sea_sour_out = pd.json_normalize(final_bing_get_source)

b_sea_sour_out['collect_url'] = [i[0] for i in collect_url]
b_sea_sour_out['type'] = 'bing_search'
```

The successfully scraped data and the data obtained from Bing search are concatenated.

```python
final_out_df = pd.concat([from_soufound,b_sea_sour_out])
```

The head of the combined DataFrame is displayed.

```python
final_out_df[final_out_df['avg_salary'].notna()].groupby(['id','source']).size().reset_index().sort_values('id').head()
```

The first value of the 'collect_url' column is shown.

```python
final_out_df['collect_url'][0].values
```

The length of the initial scraping results (`result`) is shown.

```python
len(result)
```

The count of rows in `final_out_df` where 'avg_salary' is NaN and 'symbol'/'crc_code' are also NaN is displayed.

```python
len(final_out_df[final_out_df['avg_salary'].isna() & final_out_df['crc_code'].isna()]['collect_url'].values)
```

A check is performed to see if a specific URL exists in the `avoid_duplicata_url` list.

```python
"https://www.erieri.com/salary/job/it-software-engineer/malaysia" in avoid_duplicata_url
```

The final DataFrame is filtered to include only rows with a non-null 'avg_salary'.

```python
final_out_mdf = final_out_df[final_out_df['avg_salary'].notna()]
```

The 'msa_final_mdf' DataFrame is created by merging `test_input_df` with the filtered `final_out_mdf` and adding a 'locations_type' column.

```python
msa_final_mdf = pd.merge(test_input_df,final_out_mdf,on='id',how='left')
msa_final_mdf['locations_type'] = 'Msa'
```

The value counts for the 'type' column in `msa_final_mdf` are shown.

```python
msa_final_mdf['type'].value_counts()
```

Rows in `msa_final_mdf` where 'symbol' and 'crc_code' are NaN are displayed.

```python
msa_final_mdf[msa_final_mdf['symbol'].isna() & msa_final_mdf['crc_code'].isna()]
```

The counts of entries grouped by 'id' and 'source' in `msa_final_mdf` are displayed.

```python
msa_final_mdf.groupby(['id','source']).size().reset_index().sort_values('id').head()
```

The columns of `msa_final_mdf` are listed.

```python
msa_final_mdf.columns
```

The head of `msa_final_mdf` is shown.

```python
msa_final_mdf.head()
```

## Country Harvest

This section focuses on harvesting data at the country level, likely for broader salary trend analysis.

A DataFrame `country_to_bing` is created by selecting unique combinations of 'Job Role' and 'Country' from `test_input_df`.

```python
country_to_bing = test_input_df.drop_duplicates(['Job Role','Country'])
country_to_bing['id'] = range(len(country_to_bing))
```

The 'source' column is added and then exploded. The original 'source' column is dropped.

```python
country_to_bing['source'] =  [['payscale','salary','salaryexplorer','erieri','worldsalaries','salary.com','talent']] * len(country_to_bing)
country_to_bing_df = country_to_bing.explode('source')
country_to_bing.drop('source',axis=1,inplace=True)
```

Query parts for Bing search are generated based on country-level data.

```python
country_bing_query = query_part = country_to_bing_df.groupby('id').apply(lambda x: {'job_role':x['Job Role'].values[0],'location':x['Location'].values[0],'country':x['Country'].values[0],'source':[i for i in x['source'].to_list() if i is not None],'keyword':x['Keyword'].values[0],'id':x['id'].values[0]}).to_list()
```

The first country-level query part is displayed.

```python
country_bing_query[0]
```

The Bing search is executed for country-level data.

```python
C_collect_result_bing,C_collect_url,C_final_bing_get_source = await bing_validations_func(country_bing_query)
```

The results from the country-level Bing search are shown.

```python
C_collect_result_bing
```

A check is performed to ensure that `C_final_bing_get_source` has data, and if not, it's padded with None dictionaries.

```python
if 'title' not in C_final_bing_get_source:
  C_final_bing_get_source = [{'title':None,'year':None,'crc_code':None,'avg_salary':None,'low_salary':None,'high_salary':None,'id':None,'source':None,'res_url':None,'month_year':None}]*len(C_final_bing_get_source)
```

The results from the country-level Bing search are normalized into a DataFrame, and relevant columns are added.

```python
country_out_df = pd.json_normalize(C_final_bing_get_source)
country_out_df['collect_url'] = [i[0] for i in C_collect_url]
country_out_df['type'] = 'bing_search'
country_out_df['locations_type'] = 'Country'

country_out_df = country_out_df[country_out_df['avg_salary'].notna()]
```

The DataFrame `country_out_df` is filtered to exclude rows with missing 'avg_salary'.

```python
country_out_df = country_out_df[country_out_df['avg_salary'].isna()]
```

The `country_to_bing` DataFrame is merged with the `country_out_df` to create `country_cost_mdf`.

```python
country_cost_mdf = pd.merge(country_to_bing,country_out_df,on="id",how="left")
```

The `country_cost_mdf` is filtered to keep only rows with a non-null 'avg_salary'.

```python
country_cost_mdf = country_cost_mdf[country_cost_mdf['avg_salary'].notna()]
```

The `msa_final_mdf` and `country_cost_mdf` DataFrames are concatenated into `cost_final_out`.

```python
cost_final_out = pd.concat([msa_final_mdf,country_cost_mdf])
```

The final DataFrame, filtered for non-null 'avg_salary', is displayed.

```python
cost_final_out[cost_final_out['avg_salary'].notna()]
```

A final merge is performed to add the 'S.No.' and 'Location' columns from the original `input_df`.

```python
fin_df_cle = pd.merge(cost_final_out,input_df[['S.No.','Location']],on="S.No.",how="left")
```

The columns of the final DataFrame `fin_df_cle` are listed.

```python
fin_df_cle.columns
```

The DataFrame is filtered to include only rows with a non-null 'avg_salary'.

```python
fin_df_cle = fin_df_cle[fin_df_cle['avg_salary'].notna()]
```

The final cleaned DataFrame is displayed.

```python
fin_df_cle
```

```python
# fin_df_cle.to_excel('/content/drive/MyDrive/Company Projects/Cost of Talent Harvesting from Secondary Sources/datas/.xlsx',index=False)
```
```