def run_incremental_etl():


	from sqlalchemy import create_engine, text
	import requests
	import json
	from time import sleep
	import pandas as pd
	import numpy as np
	import time
	from datetime import datetime
	from psycopg2.extras import execute_batch


	#Define database connection information
	host = "65.109.141.219"
	port = "5432"
	database = "seismic_db"
	user = "bbda_team_3"
	password = "bbda_team_3_pass"

	engine = create_engine(f'postgresql+psycopg2://{user}:{password}@{host}:{port}/{database}')

	def get_last_ingestion_time(engn):
		query = "SELECT MAX(updated) FROM events_fct;"
		with engn.connect() as conn:
			return conn.execute(text(query)).scalar()

	def to_usgs_timestamp(ts):
		return ts.strftime("%Y-%m-%dT%H:%M:%SZ")

	last_updated = get_last_ingestion_time(engine)

	if last_updated is None:
		 #fallback safety net
		 last_updated_usgs = "2025-11-01T00:00:00Z"
	else:
		 last_updated_usgs = to_usgs_timestamp(last_updated) 

	print(last_updated_usgs)

	def get_data(last_updated_usgs):

		all_events = []
		all_metadata = []

		limit = 10000 #start with a ten thousand events limit to avoid the error with the 20000 limit
		offset = 1


		while True:
			base_url="https://earthquake.usgs.gov/fdsnws/event/1/query"
			params ={
			"format":"geojson",
			"updatedafter":last_updated_usgs,
			"limit":limit, #highest limit 20000
			"orderby":"time-asc",
			"offset":offset,
			"eventtype":"earthquake",
			"nodata":404}
			
			response = requests.get(base_url,params=params)
			if response.status_code > 400:
				raise Exception(f"USGS API failure:{response.status_code}")
				
			print(f"{response.status_code}:Connection successful! Data returned.")
			
			events = response.json()
			all_events.extend(events["features"])
			all_metadata.append(events["metadata"])
			
			if len(events["features"]) == limit:
				offset = offset + limit
				print(offset)
				time.sleep(1)
			elif len(events["features"]) < limit:
				break
				
		# Perform a check in the number of records and events that exist in the metadata and events list
		print(f"{len(all_metadata)} records exists in the metadata list")
		print(f"{len(all_events)} event exists in the events list")
		
		#prepare all event information and append them in the event list that will be used for the creation of the dataframe
		event_list = []

		for event in all_events:
			event_dict = {}
			event_dict["id"]=event["id"]
			event_dict["longitude"] = event["geometry"]["coordinates"][0]
			event_dict["latitude"] = event["geometry"]["coordinates"][1]
			event_dict["depth"] = event["geometry"]["coordinates"][2]
			event_dict["mag"] = event["properties"]["mag"]
			event_dict["place"] = event["properties"]["place"]
			event_dict["time"] = event["properties"]["time"]
			event_dict["updated"] = event["properties"]["updated"]
			#event_dict["url"] = event["properties"]["url"]
			#event_dict["detail"] = event["properties"]["detail"]
			event_dict["status"] = event["properties"]["status"]
			event_dict["tsunami"] = event["properties"]["tsunami"]
			event_dict["sig"] = event["properties"]["sig"]
			event_dict["net"] = event["properties"]["net"]
			event_dict["type"] = event["properties"]["type"]
			event_dict["felt"] = event["properties"].get("felt",None)
			event_dict["cdi"] = event["properties"].get("cdi",None)
			event_dict["mmi"] = event["properties"].get("mmi",None)
			event_dict["alert"] = event["properties"].get("alert",None)
			event_dict["nst"] = event["properties"].get("nst",None)
			event_dict["dmin"] = event["properties"].get("dmin",None)
			event_dict["rms"] = event["properties"].get("rms",None)
			event_dict["gap"] = event["properties"].get("gap",None)
			event_dict["magtype"] = event["properties"].get("magType",None)
			event_list.append(event_dict)
			
		df_events = pd.DataFrame(event_list)
		df_metadata = pd.DataFrame(all_metadata)

		return df_events, df_metadata


	def preprocess_data(raw_data):

		# Rename columns
		raw_data.rename(columns={"depth": "depth_km"}, inplace=True)
		raw_data.rename(columns={"sig": "significance_adj"}, inplace=True)
		raw_data.rename(columns={"mag": "magnitude"}, inplace=True)
		raw_data.rename(columns={"net": "id_data_contributor_short"}, inplace=True)
		raw_data.rename(columns={"nst": "num_of_stations"}, inplace=True)
		raw_data.rename(columns={"dmin": "min_dist_to_station_degrees"}, inplace=True)
		raw_data.rename(columns={"gap": "station_azimuthal_gap_degrees"}, inplace=True)
		raw_data.rename(columns={"rms": "arrival_time_residual_rms_sec"}, inplace=True)
		
		# Create column distance in kilometers from the earthquake's epicenter to the nearest location
		raw_data["km_to_location"] = raw_data["place"].str.extract(r'^(\d+)\s*km').astype("float")
		
		# Create column direction from the earthquake's epicenter to the location
		raw_data["direction_to_location"] = raw_data["place"].str.extract(r'^\d+\s*km\s+([A-Z]+)')
		
		# Create column location for the nearest location to the earthquake's epicenter
		raw_data["location"] = raw_data["place"].str.extract(r'of\s+(.*)$')
		raw_data["location"] = raw_data["location"].fillna(raw_data["place"])
		split_cols = raw_data['location'].str.split(',', n=1)


		raw_data['location'] = split_cols.apply(lambda x: x[0].strip())
		raw_data['region'] = split_cols.apply(lambda x: x[1].strip() if len(x) > 1 else None)

		raw_data['location'] = raw_data['location'].fillna('Unknown')
		raw_data['region'] = raw_data['region'].fillna('Unknown')
		
		# Turn 'magtype' values into lower case letters, preserving None
		raw_data["magtype"] = raw_data["magtype"].fillna('Unknown')
		raw_data["magtype"] = raw_data["magtype"].apply(lambda x: x.lower() if isinstance(x, str) else x)
		

		# Create column 'magtype_fullname' based on the magtype column
		magtype_full = {
			"mww": "W‑Phase Moment Magnitude",
			"mw": "Moment Magnitude",
			"mwc": "Centroid Moment Magnitude",
			"mwb": "Body-Wave Magnitude (long-period, moment-based)",
			"mwr": "Regional Moment Magnitude",
			"ms": "Surface‑Wave Magnitude",
			"ms20": "Surface‑Wave Magnitude",
			"mb": "Body-Wave Magnitude (short-period)",
			"mfa": "Felt-Area Magnitude",
			"ml": "Local Magnitude (Richter)",
			"mlg": "Lg Body-Wave Magnitude (short-period)",
			"mb_lg": "Lg Body-Wave Magnitude (short-period)",
			"md": "Duration Magnitude",
			"mi": "Integrated P‑Wave Magnitude",
			"mwp": "Integrated P‑Wave Magnitude",
			"me": "Energy Magnitude",
			"mh": "Misc / Non-standard Magnitude",
			"finite fault": "Modeling - Finite Fault Magnitude",
			"mint": "Intensity Magnitude",
			"unkwown": "Unknown"
		}

		description = {
			"mww": "Major earthquake. Can cause serious damage over larger areas.",
			"mw": "Can cause damage to poorly constructed buildings and other structures in areas up to about 100 kilometers across where people live.",
			"mwc": "Major earthquake. Can cause serious damage over larger areas.",
			"mwb": "Can cause damage to poorly constructed buildings and other structures in areas up to about 100 kilometers across where people live.",
			"mwr": "Major earthquake. Can cause serious damage over larger areas.",
			"ms": "At most slight damage to well-designed buildings. Can cause major damage to poorly constructed buildings over small regions.",
			"ms20": "At most slight damage to well-designed buildings. Can cause major damage to poorly constructed buildings over small regions.",
			"mb": "Often felt, but rarely cause damage.",
			"mfa": "Often felt, but rarely cause damage.",
			"ml": "Often felt, but rarely cause damage.",
			"mlg": "Often felt, but rarely cause damage.",
			"mb_lg": "Often felt, but rarely cause damage.",
			"md": "Often felt, but rarely cause damage.",
			"mi": "Can cause damage to poorly constructed buildings and other structures in areas up to about 100 kilometers across where people live.",
			"mwp": "Major earthquake. Can cause serious damage over larger areas.",
			"me": "Great earthquake. Can cause serious damage and loss of life in areas several hundred kilometers across.",
			"mh": "Recorded on local seismographs, but generally not felt.",
			"finite fault": "Great earthquake. Can cause serious damage and loss of life in areas several hundred kilometers across.",
			"mint": "Often felt, but rarely cause damage.",
			"mun": "Recorded on local seismographs, but generally not felt.",
			"unknown": "Recorded on local seismographs, but generally not felt."}

		raw_data["magtype_fullname"] = raw_data["magtype"].map(magtype_full)
		raw_data["description"] = raw_data["magtype"].map(description)
		
		# Convert events' time from epoch time in milliseconds to UTC timestamp
		raw_data["time"] = pd.to_datetime(raw_data["time"], unit="ms", utc=True)
		raw_data["occured_date"] = raw_data["time"].dt.normalize()
		
		raw_data["updated"] = pd.to_datetime(raw_data["updated"], unit="ms", utc=True)
		raw_data["updated_event_date"] = raw_data["updated"].dt.normalize()

		raw_data["id_data_contributor_short"] = raw_data["id_data_contributor_short"].fillna("unknown")
		raw_data["id_data_contributor_short"] = raw_data["id_data_contributor_short"].apply(lambda x: x.lower() if isinstance(x, str) else x)

		data_contributors_full = {
		 'aae': 'Geophysical Observatory, Adis Abeba University, Ethiopia',
		 'aam': 'University of Michigan, Ann Arbor, USA',
		 'aci': 'Universita di Calabria, Cosenza, Italy',
		 'acp': 'Autoridad del Canal de Panama, Balboa-Ancon, Panama',
		 'ade': 'Primary Industries and Resources SA, Adelaide, S.A., Australia',
		 'ags': 'USGS Alaska Seismic Project, Menlo Park, California, USA',
		 'ak': 'Alaska Earthquake Center (aka AEI, AEIC)',
		 'alg': 'CRAAG, Alger-Bouzareah, Algeria',
		 'alq': 'Albuquerque Seismological Laboratory, Albuquerque, New Mexico, USA',
		 'anza': 'Anza Seismic Network, IGPP, UC San Diego, La Jolla, California, USA',
		 'aro': "Observatoire Geophysique d'Arta, Djibouti",
		 'asrs': 'GSRAS Siberian Branch, Altay-Sayan Seis. Ctr., Novosibirsk, Russia',
		 'at': 'National Tsunami Warning Center (aka ATWC)',
		 'ath': 'National Observatory of Athens, Greece',
		 'atl': 'Georgia Institute of Technology, Atlanta, USA',
		 'atlas': 'USGS ShakeMap Atlas',
		 'atx': 'University of Texas Institute for Geophysics, Austin, USA',
		 'aust': 'Geoscience Australia, Canberra, ACT, Australia',
		 'av': 'Alaska Volcano Observatory',
		 'awib': 'Alfred Wegener Inst. of Polar and Marine Research, Bremerhaven, Germany',
		 'azer': 'Rep. Center of Seismic Survey, Azerbaijan Academy of Science, Baku',
		 'azur': 'Geosciences Azur, Universite de Nice Sophia-Antipolis, Valbonne, France',
		 'bari': 'Osservatorio Sismologico, Universita degli Studi di Bari, Italy',
		 'basv': 'British Antarctic Survey, Cambridge, England, UK',
		 'bdf': 'Observatorio Sismologico, Universidade de Brasilia, Brazil',
		 'belr': 'Inst. of Geochem. and Geophysics, Belarus Academy of Science, Minsk',
		 'beo': 'Seismological Survey of Serbia, Belgrade, Serbia',
		 'ber': 'Institutt for geovitenskap, Universitetet i Bergen, Norway',
		 'bgrd': 'Bundesanstalt fur Geowissenschaften und Rohstoffe, Hannover, Germany',
		 'bgs': 'British Geological Survey, Edinburgh, United Kingdom',
		 'bhd': 'Seismology Unit, Scientific Research Council, Baghdad, Iraq',
		 'bhky': 'University of Kentucky, Lexington, USA',
		 'bhl': 'Conseil National de la Recherche Scientifique, Beirut, Lebanon',
		 'bji': 'China Earthquake Administration, Beijing, China',
		 'bkk': 'Meteorological Department, Bangkok, Thailand',
		 'bkn': 'Procurement Executive, Ministry of Defence, Blacknest, UK',
		 'bla': 'Virginia Polytechnic Institute and State University, Blacksburg, USA',
		 'blmy': 'Indian Point Network, Woodward-Clyde Consultants, New Jersey, USA',
		 'bly': 'Institute for Material Testing, Banja Luka, Bosnia and Herzegovina',
		 'bmu': 'Bahrain Meteorological Service, Bahrain',
		 'bng': 'Inst. de Recherche pour le Developpement, Bangui, Cen. African Rep.',
		 'bns': 'Geologisches Inst. der Universitat Koln, Bergisch Gladbach, Germany',
		 'bog': 'Instituto Geofisico, Universidad Javeriana, Bogota, Colombia',
		 'bou': 'University of Colorado, Boulder, USA',
		 'bra': 'Geofyzikalny ustav SAV, Bratislava, Slovakia',
		 'brg': 'Seismologisches Observatorium, Berggiesshubel, Germany',
		 'brk': 'University of California, Berkeley, USA',
		 'brl': 'Freie Universitat Berlin, Berlin, Germany',
		 'brs': 'University of Queensland, Brisbane, Australia',
		 'bse': 'Boise State University, Idaho, USA',
		 'buc': 'National Institute for Earth Physics, Bucharest-Magurele, Romania',
		 'bud': 'Hungarian Seismological Institute, Budapest',
		 'bug': 'Ruhr-Universitaet, Bochum, Germany',
		 'bul': 'Goetz Observatory, Bulawayo, Zimbabwe',
		 'but': 'Montana Bureau of Mines and Geology, Butte, USA',
		 'bykl': 'GSRAS Siberian Branch, Baykal Regional Seis. Center, Irkutsk, Russia',
		 'byt': 'Central Institute of Mines, Katowice, Poland',
		 'cam': 'Massachusetts Institute of Technology, Cambridge, USA',
		 'can': 'Australian National University, Canberra, ACT, Australia',
		 'car': 'FUNVISIS, Caracas, Venezuela',
		 'casc': 'Central American Seismic Center, San Jose, Costa Rica',
		 'cat': 'Instituto Scienze della Terra, Catania, Italy',
		 'cdmg': 'California Division of Mines and Geology, Sacramento, USA',
		 'cdpj': 'Nat. Research Ctr for Disaster Prevention, Ibaraki-ken, Japan--now NIED',
		 'cdr': "Commissariat a l'Energie Atomique (CEA) Fontenay aux Roses, France",
		 'cdwr': 'California Department of Water Resources, Sacramento, USA',
		 'cels': 'Comision Hidroelectrica del Rio Lempa, El Salvador',
		 'ceri': 'Center for Earthquake Research and Information, Memphis, Tennessee',
		 'cff': 'Inst. et Observatoire de Physique du Globe, Clermont-Ferrand, France',
		 'cgs': 'California Geological Survey',
		 'chc': 'University of North Carolina, Chapel Hill, USA',
		 'ci': 'California Integrated Seismic Network: Southern California Seismic Network (Caltech, USGS Pasadena, and Partners) (aka PAS)',
		 'cll': 'Geophysikalisches Observatorium, Univ. Leipzig, Collm, Germany',
		 'cnrm': 'Centre National de la Recherche Scient. et Tech., Rabat, Morocco',
		 'cor': 'College of Oceanography, Oregon State University, Corvallis, USA',
		 'crt': 'Instituto Andaluz de Geofisica, Universidad de Granada, Spain',
		 'csc': 'University of South Carolina, Columbia, USA',
		 'csem': 'Centre Sismologique Euro-Mediterraneen, Bruyeres-le-Chatel, France',
		 'css': 'Geological Survey Department, Nicosia, Cyprus',
		 'dal': 'Southern Methodist University, Dallas, Texas, USA',
		 'dbn': 'Koninkijk Nederlands Meteorologisch Instituut, De Bilt, Netherlands',
		 'dda': 'Directorate of Disaster Affairs, Lodumlu, Ankara, Turkey',
		 'desu': 'CADAFE, Desarrollo Uribante Caparo (DESURCA), San Cristobal, Venezuela',
		 'dhmr': 'National Seismological Observatory Center, Dhamar, Yemen',
		 'dias': 'Dublin Institute for Advanced Studies, Ireland',
		 'dja': 'Badan Meteorologi dan Geofisika, Jakarta, Indonesia',
		 'dme': 'Department of Minerals and Energy, Pretoria, South Africa',
		 'dmn': 'Department of Mines and Geology, Kathmandu, Nepal',
		 'dngm': 'Direccao Nacional de Geologia, Maputo, Mozambique',
		 'dnk': 'Danmarks og Gronlands Geologiske Undersogelse, Copenhagen, Denmark',
		 'doe': 'US Department of Energy (and predecessors) -- explosions',
		 'dri': 'Disaster Prevention Research Institute, Kyoto University, Japan',
		 'drs': 'GSRAS, Dagestan Regional Seismological Center, Makhachkala, Russia',
		 'dsit': 'State Water Works Division (DSI), Ankara, Turkey',
		 'dtm': 'Carnegie Institution of Washington, Washington, DC, USA',
		 'duke': 'Duke Power Company, South Carolina, USA',
		 'ecx': 'RESNOM, CICESE, Ensenada, Baja California, Mexico',
		 'edm': 'University of Alberta, Edmonton, Canada',
		 'eni': 'Ente Nazionale Idrocarburi, Italy',
		 'ent': 'Geological Survey and Mines Department, Entebbe, Uganda',
		 'ept': 'Kidd Seismological Observatory, University of Texas, El Paso, USA',
		 'erc': 'Centro Ettore Majorana, Erice, Italy',
		 'erij': 'Earthquake Research Institute, Univ. of Tokyo, Japan',
		 'euo': 'Department of Geological Sciences, University of Oregon, Eugene, USA',
		 'ew': 'ShakeAlert® Earthquake Early Warning System (USGS and university partners)',
		 'exp': 'Explosion parameters from any group other than DOE or predecessors',
		 'fbb': 'Geologisches Landesamt Baden-Wuerttemberg (LEDBW), Freiburg, Germany',
		 'fdf': 'IPG Observatoire Geophysique, St. Pierre, Martinique',
		 'fir': 'Universita Degli Studi di Firenze, Firenze, Italy',
		 'flag': 'Arizona Earthquake Information Center, Flagstaff, USA',
		 'fnet': 'F-net Broadband Seismograph Network, University of Tokyo, Japan',
		 'fog': 'Osservatorio V. Nigri, Foggia, Italy',
		 'fur': 'Geophysikalisches Obs. der Univ. Muenchen, Fuerstenfeldbruck, Germany',
		 'gar': 'Complex Seismological Expedition, Garm, Tajikistan',
		 'gbzt': 'TUBITAK, Marmara Research Center, Gebze, Turkey',
		 'gcg': 'INSIVUMEH, Guatemala City, Guatemala',
		 'gcmt': 'Lamont-Doherty Earth Observatory Global CMT project, New York, USA',
		 'gen': 'Dipart. Studio del Territorio e Risorse, Universita di Genova, Italy',
		 'geot': 'Teledyne Geotech Corporation, Garland, Texas, USA',
		 'gfu': 'Geofyzikalni ustav Akademie vid Ceske republiky, Praha, Czech Republic',
		 'gfz': 'GeoForschungsZentrum Potsdam, Telegrafenberg, Potsdam, Germany',
		 'gia': 'Geophysical Institute, Univ. of Alaska, Fairbanks, USA',
		 'gii': 'Geophysical Institute of Israel, Lod, Israel',
		 'gol': 'Geophysics Department, Colorado School of Mines, Golden, USA',
		 'gom': 'Observatoire Volcanologique de Goma, Goma, Dem. Republic of the Congo',
		 'grc': 'Observatoire Sismologique, Garchy, France',
		 'grf': 'BGR, Zentralobservatorium Graefenberg, Erlangen, Germany',
		 'grn': 'Lab. de Geophysique Interne et de Tectonophysique, Grenoble, France',
		 'gsdm': 'Geological Survey Department of Malawi, Zomba, Malawi',
		 'guc': 'Departamento de Geofisica, Universidad de Chile, Santiago',
		 'guv': 'CVG Electrificacion del Caroni (EDELCA) Guri, Venezuela',
		 'hacu': 'Hacettepe University, Ankara, Turkey',
		 'hdc': 'Universidad Nacional, Campus Omar Dengo, Heredia, Costa Rica',
		 'hel': 'Seismologian Laitos, Helsingin Yliopisto, Helsinki, Finland',
		 'hfs': 'The Swedish Defence Research Agency, FOI, Stockholm, Sweden',
		 'hig': 'Hawaii Institute of Geophysics, Honolulu, USA',
		 'hkc': 'Hong Kong Observatory, Kowloon, Hong Kong, China',
		 'hkt': 'University of Texas Marine Science Institute, Galveston, USA (now ATX)',
		 'hlw': 'National Research Inst. of Astronomy and Geophysics, Helwan, Egypt',
		 'hnr': 'Ministry of Natural Resources, Honiara, Solomon Islands',
		 'hon': 'NOAA, Pacific Tsunami Warning Center, Honolulu, Hawaii',
		 'hrs': 'Earthquake and Volcano Observatory, Hirosaki University, Japan',
		 'hrv': 'Harvard University, Cambridge, Massachusetts',
		 'hss': 'Inst. of Seismology and Volcanology, Hokkaido Univ., Sapporo, Japan',
		 'hv': 'Hawaiian Volcano Observatory',
		 'hyb': 'National Geophysical Research Institute, Hyderabad, India',
		 'ice': 'Instituto Costariccense de Electricidad, San Jose, Costa Rica',
		 'idc': 'Internation Data Center',
		 'igil': 'Inst. Geofisico do Infante D. Luis, Univ. de Lisboa, Lisbon, Portugal',
		 'iim': 'Instituto de Ingenieria, UNAM, Mexico City, Mexico',
		 'indr': 'Inst. Nac. de Recursos Hidraulicos, Santo Domingo, Dominican Rep.',
		 'inel': 'Idaho Nat. Engineering and Environmental Laboratory, Idaho Falls, USA',
		 'inet': 'Instituto Nicaraguense de Estudios Territoriales, Managua, Nicaragua',
		 'inmg': 'Instituto de Meteorologia, Lisbon, Portugal',
		 'inpp': 'Ignalina Nuclear Power Plant, Ignalina, Lithuania',
		 'intv': 'INTEVEP, Caracas, Venezuela',
		 'iny': 'Cornell University, Ithaca, New York, USA',
		 'ipec': 'Ustav fyziky Zeme, Masaryk University, Brno, Czech Republic',
		 'irsa': 'Institutul Roman de Seismologie Aplicata, Bucharest, Romania',
		 'isc': 'International Seismological Centre, UK',
		 'iscgem': 'ISC-GEM',
		 'isk': 'Kandilli Observatory & Earthquake Research Inst., Istanbul, Turkey',
		 'ismp': 'USGS Induced Seismicity Project',
		 'ist': 'Istanbul Technical University, Maslak, Istanbul, Turkey',
		 'istp': 'Instituto Superior Tecnico, Lisbon, Portugal',
		 'jck': 'Geologisches Landesamt Nordrhein-Westfalen, Krefeld, Germany',
		 'jen': 'Inst. fuer Geowissenschaften, Friedrich-Schiller-Univ., Jena, Germany',
		 'jhi': 'Regional Research Laboratory, Jorhat, India',
		 'jma': 'Japan Meteorological Agency, Tokyo, Japan',
		 'jrq': 'Centro de Geociencias, UNAM, Queretaro, Mexico',
		 'jsn': 'University of the West Indies, Mona, Jamaica',
		 'jso': 'Jordan Seismological Observatory, Amman',
		 'kazk': 'Seismological Institute, Kazakhstan Academy of Sciences, Almaty',
		 'kbc': 'Institut de Recherches Geologiques et Minieres, Ekona, Cameroon',
		 'kgs': 'Kansas Geological Survey, University of Kansas, Lawrence, USA',
		 'kisr': 'Kuwait Institute for Scientific Research, Safat, Kuwait',
		 'klm': 'Malaysian Meteorological Department, Petaling Jaya, Selangor, Malaysia',
		 'knet': 'Kyrgyz Broadband Seismic Network, La Jolla, Calif. and Kyrgyzstan',
		 'kors': 'GSRAS, Kola Regional Seismological Center, Apatity, Russia',
		 'kowa': "Ecole Nationale d'Ingenieurs, Departement de Geologie, Bamako, Mali",
		 'krsc': 'GSRAS, Kamchatka Regional Seismo. Center, Petropavlovsk, Russia',
		 'krw': 'Geophysikalisches Institut, Karlsruhe, Germany',
		 'krym': 'Crimean Geophysical Institute, Ukraine Academy of Science, Ukraine',
		 'kuk': 'Ghana Geological Survey Department, Accra, Ghana',
		 'kyrg': 'Institute of Seismology, Kyrgyzstan Academy of Sciences, Bishkek',
		 'kyt': 'Faculty of Science, Kyoto University, Japan',
		 'lasa': 'Large Aperture Seismic Array, Billings, Montana (closed)',
		 'lbtb': 'Geological Survey of Botswana, Lobatse, Botswana',
		 'ld': 'Lamont-Doherty Cooperative Seismographic Network',
		 'ldg': 'CEA Lab. de Detection et de Geophysique, Bruyeres-le-Chatel, France',
		 'ldn': 'University of Western Ontario, London, Ontario, Canada',
		 'ldsn': 'Libyan Center for Remote Sensing and Space Science, Tripoli, Libya',
		 'lei': 'Institut fuer Geophysik und Geologie, Universitaet Leipzig, Germany',
		 'lgs': 'Lithuanian Geological Survey, Vilnius, Lithuania',
		 'lic': "Station Geophysique de Lamto, N'Douci, Cote d'Ivoire",
		 'lim': 'Instituto Geofisico del Peru, Lima, Peru',
		 'ljc': 'Inst. of Geop. and Planet. Phys., UC San Diego, La Jolla, Calif, USA',
		 'lju': 'ARSO, Urad za seizmologijo, Ljubljana, Slovenia',
		 'lli': 'Instituto Internazionale di Vulcanologia--CNR, Catania, Italy',
		 'lmm': 'Servico Meteorologico de Mocambique, Maputo, Mozambique (closed)',
		 'loa': 'Los Alamos Scientific Laboratories, Los Alamos, New Mexico, USA',
		 'lpa': 'Observatorio Astronomico, Univ. Nacional de La Plata, Argentina',
		 'lpz': 'Observatorio San Calixto, La Paz, Bolivia',
		 'lsz': 'Geological Survey Department, Lusaka, Zambia',
		 'lub': 'Texas Tech University, Lubbock, USA',
		 'lvm': 'Lawrence Livermore National Laboratory, Livermore, California, USA',
		 'lvv': 'Carpathian Seismo. Dept., Ukraine Academy of Science, Lviv, Ukraine',
		 'lwi': 'Departement de Geophysique, Lwiro, Democratic Republic of the Congo',
		 'macro': 'Macroseismic location',
		 'mb': 'Montana Bureau of Mines and Geology',
		 'mbo': "Institut de Recherche pour le Developpement, M'Bour, Senegal",
		 'mdd': 'Instituto Geografico Nacional, Madrid, Spain',
		 'mel': 'Seismology Research Centre, Melbourne, Australia',
		 'meri': 'Maharashtra Engineering Research Institute, Nashik, India',
		 'mes': 'Instituto Geofisico e Geodetico, Messina, Italy',
		 'mhi': 'Seismological Observatory, Mashhad, Iran',
		 'mnlo': 'USGS National Center for Earthquake Research, Menlo Park, Calif, USA',
		 'mnm': 'University of Minnesota, Minneapolis, USA',
		 'mold': 'Institute of Geophysics and Geology, Chisinau, Moldova',
		 'mrb': 'Institut Cartografic de Catalunya (ICC), Barcelona, Spain',
		 'msco': 'Mesa State College, Grand Junction, Colorado, USA',
		 'msku': 'Universite des Sciences et Techniques de Masuku, Franceville, Gabon',
		 'mso': 'University of Montana, Missoula, USA',
		 'mtat': 'Mineral Research and Exploration Institute (MTA), Ankara, Turkey',
		 'mui': 'Geophysics Department, Ferdowsi University, Mashhad, Iran',
		 'mvov': 'Montserrat Volcano Observatory, Mango Hill, Montserrat',
		 'nai': 'Geology Department, University of Nairobi, Nairobi, Kenya',
		 'nao': 'NTNF/NORSAR, Kjeller, Norway',
		 'nars': 'NARS network, University of Utrecht, The Netherlands',
		 'nasc': 'National Antarctic Scientific Center of Ukraine, Kiev, Ukraine',
		 'nat': 'Departamento de Fisica Teorica e Experimental, UFRN, Natal, Brazil',
		 'nc': 'California Integrated Seismic Network: Northern California Seismic System (UC Berkeley, USGS Menlo Park, and Partners)',
		 'ndi': 'India Meteorological Department, New Delhi',
		 'ne': 'New England Seismic Network',
		 'ned': 'Delaware Geological Survey, Newark',
		 'ners': 'GSRAS, Northeastern Regional Seismological Center, Magadan, Russia',
		 'ngy': 'RCSVDM, Graduate School of Environmental Studies, Nagoya Univ., Japan',
		 'nic': 'Geological Survey Department, Nicosia, Cyprus',
		 'nied': 'Nat. Res. Inst. for Earth Sci. and Disaster Prevention, Tsukuba, Japan',
		 'nipr': 'National Institute of Polar Research, Tokyo, Japan',
		 'nm': 'New Madrid Seismic Network',
		 'nn': 'Nevada Seismological Laboratory',
		 'nnc': 'Nat. Nuclear Center, Inst. of Geophysical Research, Almaty, Kazakhstan',
		 'nou': 'Institut de Recherche pour le Developpement, Noumea, New Caledonia',
		 'nsau': 'National Space Agency of Ukraine, Kiev, Ukraine',
		 'nssc': 'National Syrian Seismological Center, Damascus',
		 'nssp': 'National Survey of Seismic Protection, Yerevan, Armenia',
		 'obm': 'Mongolian Academy of Sciences, Ulaanbaatar',
		 'obn': 'GSRAS, Russian National Seismological Center, Obninsk, Russia',
		 'ogso': 'OhioSeis Network, Ohio Geological Survey, Columbus',
		 'ok': 'Oklahoma Geological Survey Statewide Network, Norman, USA (aka TUL, OGS)',
		 'oman': 'Department of Earth Sciences, Sultan Qaboos University, Al-Khod, Oman',
		 'ompt': 'Observatoire Midi-Pyrenees, Toulouse, France',
		 'ott': 'Geological Survey of Canada, Ottawa, Canada',
		 'oul': 'Sodankylan Geofysiikan Observatorio, Oulun Yliopisto, Oulu, Finland',
		 'ovo': 'Osservatorio Vesuviano, Naples, Italy',
		 'pal': 'Lamont-Doherty Earth Observatory, Palisades, New York. USA',
		 'par': 'Institut de Physique du Globe, Univ. P et M Curie, Paris, France',
		 'pda': 'Instituto de Meteorologia, Obs. Afonso Chaves, Ponta Delgada, Azores',
		 'pdg': 'Seizmoloski zavod Crne Gore, Podgorica, Montenegro',
		 'pepp': 'Princeton Earth Physics Project, Princeton, New Jersey, USA',
		 'pgc': 'Geological Survey of Canada, Pacific Geoscience Centre, Sidney, BC',
		 'pgec': 'Pacific Gas and Electric, California, USA',
		 'pins': 'Pakistan Inst. of Nuclear Science and Technology, Rawalpindi, Pakistan',
		 'pivs': 'Philippine Inst. of Volcanology & Seismology, Quezon City, Philippines',
		 'plv': 'Inst. of Geophysics, Vietnamese Acad. of Science and Technology, Hanoi',
		 'pmg': 'Geological Survey, Port Moresby, Papua New Guinea',
		 'pmr': 'National Tsunami Warning Center, Palmer, Alaska, USA',
		 'pnnl': 'Pacific Northwest National Laboratory, Richland, Washington, USA',
		 'polr': 'POLARIS Project, Ottawa, Canada',
		 'ppt': 'Laboratoire de Geophysique, Papeete, French Polynesia',
		 'pr': 'Puerto Rico Seismic Network',
		 'pre': 'Council for Geoscience, Pretoria, South Africa',
		 'pro': 'Osservatorio Valerio, Pesaro, Italy',
		 'prt': 'Osservatorio San Domenico, Prato, Italy',
		 'pt': 'Pacific Tsunami Warning Center (aka PTWC)',
		 'ptn': 'State University of New York, Potsdam, New York, USA',
		 'pto': 'Porto (Serro do Pilar), Portugal',
		 'qcp': 'Manila Observatory, Ateneo de Manila Univ., Manila, Philippines',
		 'qdm': 'Queensland Department of Mines, Brisbane, Australia',
		 'qmb': 'University of Leeds, Yorkshire, UK',
		 'que': 'Pakistan Meteorological Department, Quetta, Pakistan',
		 'qui': 'Escuela Politecnica Nacional, Quito, Ecuador',
		 'rab': 'Geological Survey, Vulcano Observatory, Rabaul, Papua New Guinea',
		 'rdj': 'Observatorio Nacional, Rio de Janeiro, Brazil',
		 'ren': 'University of Nevada, Reno, USA',
		 'rex': 'Brigham Young University - Idaho, Rexburg, Idaho, USA',
		 'rey': 'Veourstofa Islands, Reykjavik, Iceland',
		 'ript': 'Research Inst. of Pulse Technique, Ministry for Atomic Energy, Russia',
		 'rlp': 'Landeserdbebendienst Rheinland-Pfalz, Mainz, Germany',
		 'rmod': 'Russian Ministry of Defense, Russia',
		 'rom': 'Istituto Nazionale di Geofisica e Vulcanologia, Rome, Italy',
		 'rsnc': 'Red Sismica Nacional de Colombia, INGEOMINAS, Bogota, Colombia',
		 'rspr': 'Red Sismica de Puerto Rico, Universidad de Puerto Rico, Mayaguez',
		 'ruvs': 'Rede Universitaria de Vigilancia Sismovulcanica, Sao Miguel, Azores',
		 'ryd': 'King Saud University, Riyadh, Saudi Arabia',
		 'sakl': 'Sakhalin Complex Research Institute, Novoalexandrovsk -- now SKHL net',
		 'sand': 'Sandia Laboratories, Albuquerque, New Mexico, USA',
		 'sapn': 'Emergency Management Office, Saipan, Northern Mariana Islands',
		 'sbs': 'Institut National de la Meteorologie, Tunis, Tunisia',
		 'scp': 'Pennsylvania State University, State College, USA',
		 'sdd': 'Universidad Autonoma de Santo Domingo, Dominican Republic',
		 'se': 'Center for Earthquake Research and Information',
		 'sea': 'Geophysics Program, University of Washington, Seattle, USA',
		 'seo': 'Korean Meteorological Administration, Seoul, South Korea',
		 'sfs': 'Real Instituto y Observatorio de la Armada, San Fernando, Spain',
		 'shv': 'Inst. of Seismology and Volcanology, Kyushu Univ., Shimabara, Japan',
		 'sja': 'Instituto Nacional de Prevencion Sismica, San Juan, Argentina',
		 'skhl': 'GSRAS, Sakhalin Regional Seismological Ctr., Yuzhno-Sakhalinsk, Russia',
		 'sko': 'Seismological Observatory, Skopje University, Macedonia',
		 'slc': 'University of Utah, Salt Lake City, USA',
		 'slci': 'University of Utah Research Institute, Salt Lake City, USA',
		 'slm': 'St. Louis University, St. Louis, Missouri, USA',
		 'snet': 'Servicio Nac. de Estudios Territoriales, San Salvador, El Salvador',
		 'snm': 'New Mexico Institute of Mining and Technology, Socorro, USA',
		 'snsn': 'Saudi NSN, King Abdulaziz City for Sci & Tech, Riyadh, Saudi Arabia',
		 'sof': 'Section of Seismology, Bulgarian Academy of Sciences, Sofia, Bulgaria',
		 'sors': 'Republic Hydrometeorological Inst., Banja Luka, Bosnia-Herzegovina',
		 'spec': 'Special NEIS solution',
		 'spgm': 'Service de Physique du Globe, Rabat Agdal, Morocco',
		 'srpd': 'Savannah River Laboratory, Aiken, South Carolina',
		 'ssnc': 'Centro Nacional de Investigaciones Sismologicas, Santiago de Cuba, Cuba',
		 'sso': 'Osservatorio Geofisico Sperimentale, Macerata, Italy',
		 'str': 'Ecole et Observatoire des Sciences de la Terre, Strasbourg, France',
		 'stu': 'Institut fuer Geophysik der Universitaet Stuttgart, Stuttgart, Germany',
		 'sva': 'Department of Mineral Resources, Suva, Fiji',
		 'svsa': 'Sistema de Vigilancia Sismologica dos Acores, Ponta Delgada, Azores',
		 'tajk': 'Tajikistan Academy of Sciences, Dushanbe, Tajikistan',
		 'tan': "Institut et Observatoire Geophysique d'Antananarivo, Madagascar",
		 'tap': 'Central Weather Bureau, Taipei, Taiwan',
		 'tato': 'Institute of Earth Sciences, Academia Sinica, Taipei, Taiwan',
		 'tau': 'University of Tasmania, Hobart, Australia',
		 'tbu': 'Environmental Physics Institute, Tibet University, Lhasa, China',
		 'teh': 'Institute of Geophysics, University of Tehran, Iran',
		 'the': 'Geophysical Laboratory, University of Thessaloniki, Greece',
		 'thr': 'Intl. Inst. of Earthquake Engineering and Seismology, Tehran, Iran',
		 'tif': 'Institute of Geophysics, Academy of Sciences of Georgia, Tbilisi, Georgia',
		 'tir': 'Seismological Center, Academy of Sciences of Albania, Tirana',
		 'toh': 'AOB, Graduate School of Science, Tohoku University, Sendai, Japan',
		 'tol': 'Observatorio Geofisico de Toledo, Spain (MDD network)',
		 'tri': 'Ist. Nazle. di Oceanografia e di Geof. Sperimentale, Trieste, Italy',
		 'trkm': 'Institute of Seismology, Turkmenistan Academy of Science, Ashgabat',
		 'trn': 'University of the West Indies, St. Augustine, Trinidad',
		 'tva': 'Tennessee Valley Authority, Knoxville, Tennessee',
		 'tx': 'Texas Seismological Network (TexNet) (aka TEXNET, BEG)',
		 'tzn': 'University of Dar es Salaam, Tanzania',
		 'uav': 'Laboratorio de Geofisica, Universidad de los Andes, Merida, Venezuela',
		 'ubc': 'University of British Columbia, Vancouver, B.C., Canada',
		 'ubic': "Univ. de Barcelona i Institut d'Estudis Catalans, Barcelona, Spain",
		 'ucc': 'Observatoire Royal de Belgique, Uccle, Brussels, Belgium',
		 'ucr': 'Seccion de Sismologia, Univ. de Costa Rica, San Jose, Costa Rica',
		 'udec': 'Universidad de Concepcion, Concepcion, Chile',
		 'udo': 'Centro de Sismologia, Universidad de Oriente, Cumana, Venezuela',
		 'unah': 'Universidad Nacional Autonoma de Honduras, Tegucigalpa, Honduras',
		 'unm': 'Instituto de Geofisica, UNAM, Mexico City, DF, Mexico',
		 'upa': 'Instituto de Geociencias, Universidad de Panama, Panama',
		 'upp': 'Department of Earth Sciences, Uppsala University, Uppsala, Sweden',
		 'upsl': 'University of Patras Seismological Laboratory, Patras, Greece',
		 'urs': 'Kochi University, Kochi, Japan',
		 'us': 'USGS National Earthquake Information Center, PDE (aka GS, NEIC, ADMIN, OFFICIAL)',
		 'usaf': 'US Air Force Technical Applications Center, Melbourne, Florida, USA',
		 'usav': 'USGS Alaska Volcano Observatory, Anchorage, USA',
		 'usbr': 'US Bureau of Reclamation, Denver, Colorado, USA',
		 'usc': 'University of Southern California, Los Angeles, USA',
		 'uscv': 'USGS Cascades Volcano Observatory, Vancouver WA, USA',
		 'usgs': 'US Geological Survey--other than ABQ, AGS, MNLO, NEIC, HVO and USAVO',
		 'utsu': 'Utsunomiya University, Japan',
		 'uu': 'University of Utah Seismograph Stations',
		 'uvc': 'Universidad del Valle, Cali, Colombia',
		 'uw': 'Pacific Northwest Seismic Network (aka PNSN)',
		 'uzbk': 'Institute of Seismology, Uzbekistan Academy of Sciences, Tashkent',
		 'vao': 'Inst. de Astron., Geof. e Ciencias Atmos., Univ. de Sao Paulo, Brazil',
		 'war': 'Instytutu Geofizyki, Polskiej Akademii Nauk, Warsaw, Poland',
		 'wel': 'Inst. of Geological and Nuclear Sciences, Lower Hutt, New Zealand',
		 'wes': 'Weston Observatory, Boston College, Weston, Massachusetts, USA',
		 'wien': 'Inst. fuer Meteorologie und Geophysik, Univ. Wien, Vienna, Austria',
		 'wihg': 'Wadia Institute of Himalayan Geology, Dehra Dun, India',
		 'wwc': 'Woodward-Clyde Consultants, California',
		 'yars': 'GSRAS Siberian Branch, Yakutiya Reg. Seis. Center, Yakutsk, Russia',
		 'zag': 'Geophysical Institute, University of Zagreb, Croatia',
		 'zamg': 'ZentralAnstalt fuer Meteorologie und Geodynamik, Vienna, Austria',
		 'zon': 'Universidad Nacional de San Juan, San Juan, Argentina',
		 'zur': 'Schweizerischer Erdbebendienst, Zurich, Switzerland',
		 'unknown': 'Unknown'
		 }
		
		
		raw_data["data_contributor_desc"] = raw_data["id_data_contributor_short"].map(data_contributors_full)
		
		
		description = {
		"ml": "Often felt, but rarely cause damage.",
		"mlg": "Often felt, but rarely cause damage.",
		"mb_lg": "Often felt, but rarely cause damage.",
		"md": "Often felt, but rarely cause damage.",
		"mb": "Often felt, but rarely cause damage.",
		"mfa": "Often felt, but rarely cause damage.",
		"ms": "At most slight damage to well-designed buildings. Can cause major damage to poorly constructed buildings over small regions.",
		"ms20": "At most slight damage to well-designed buildings. Can cause major damage to poorly constructed buildings over small regions.",
		"mw": "Can cause damage to poorly constructed buildings and other structures in areas up to about 100 kilometers across where people live.",
		"mww": "Major earthquake. Can cause serious damage over larger areas.",
		"mwc": "Major earthquake. Can cause serious damage over larger areas.",
		"mwb": "Can cause damage to poorly constructed buildings and other structures in areas up to about 100 kilometers across where people live.",
		"mwr": "Major earthquake. Can cause serious damage over larger areas.",
		"mwp": "Major earthquake. Can cause serious damage over larger areas.",
		"mi": "Can cause damage to poorly constructed buildings and other structures in areas up to about 100 kilometers across where people live.",
		"me": "Great earthquake. Can cause serious damage and loss of life in areas several hundred kilometers across.",
		"mint": "Often felt, but rarely cause damage.",
		"mh": "Recorded on local seismographs, but generally not felt.",
		"mun": "Recorded on local seismographs, but generally not felt.",
		"unknown": "Recorded on local seismographs, but generally not felt."
		}
		
		
		
		"""def map_magnitude(mag):
			for (low, high), info in seismic_scale.items():
				if low <= mag <= high:
					return info
			return {"description": "Unknown"}"""
		
		#raw_data["seismic_info"] = raw_data["magnitude"].apply(map_magnitude)
		#raw_data["description"] = raw_data["seismic_info"].apply(lambda x: x["description"])
		raw_data["description"] = raw_data["magtype"].map(description)
		raw_data.drop(columns=["time", "place", "type", 'felt',	'cdi',	'mmi',	'alert', 'direction_to_location'], inplace=True)
		
		return raw_data
		

	def scale_dim(ttl_data):
		scale_dim_df = ttl_data[['magtype', 'magtype_fullname', 'description']].drop_duplicates()
		return scale_dim_df

	def contributor_dim(ttl_data):
		contributor_dim_df = ttl_data[['id_data_contributor_short', 'data_contributor_desc']].drop_duplicates()
		return contributor_dim_df


	def location_dim(ttl_data):
		loc_dim_df = ttl_data[['location', 'region']].drop_duplicates()
		return loc_dim_df

	def load_dim_contributors_data(engine, processed_df, target_table_name:str):
		 
		 #sql for inserting contributors, skipping duplicates
		 insert_sql=f"""
			INSERT INTO public.{target_table_name}
			(id_data_contributor_short, data_contributor_desc)
			VALUES (:id_data_contributor_short, :data_contributor_desc)
			ON CONFLICT (id_data_contributor_short, data_contributor_desc) DO NOTHING
		"""
		 
		 with engine.begin() as conn:
			  conn.execute(
				   text(insert_sql),
				   processed_df[["id_data_contributor_short","data_contributor_desc"]].to_dict(orient="records"))
		
		 return pd.read_sql(f"SELECT * FROM public.{target_table_name}",engine)

	def load_dim_scale_data(engine, processed_df, target_table_name:str):
		 
		 #sql for inserting scales, skipping duplicates
		 insert_sql=f"""
			INSERT INTO public.{target_table_name}
			( magtype, magtype_fullname, description)
			VALUES (:magtype, :magtype_fullname, :description)
			ON CONFLICT (magtype, magtype_fullname, description) DO NOTHING
		"""
		 
		 with engine.begin() as conn:
			  conn.execute(text(insert_sql),processed_df[["magtype","magtype_fullname","description"]].to_dict(orient="records"))
		
		 return pd.read_sql(f"SELECT * FROM public.{target_table_name}",engine)

	def load_dim_location_data(engine, processed_df, target_table_name:str):
			  
		 #sql for inserting locations, skipping duplicates
		 insert_sql=f"""
			INSERT INTO public.{target_table_name}
			(location, region)
			VALUES ( :location, :region)
			ON CONFLICT (location, region) DO NOTHING
		"""
		 
		 with engine.begin() as conn:
			  conn.execute(text(insert_sql),processed_df[["location","region"]].to_dict(orient="records"))
		
		 return pd.read_sql(f"SELECT * FROM public.{target_table_name}",engine)


	def get_dim_calendar_data(engine, target_table_name:str):
		df_dates = pd.read_sql(f"SELECT * FROM public.{target_table_name}",engine)
		df_dates["full_date"] = pd.to_datetime(df_dates["full_date"], utc=True)
		return df_dates


	def events_fct(ttl_data):

		events_fct_df = ttl_data.merge(df_dim_contributors_db, left_on = ['id_data_contributor_short', 'data_contributor_desc'], right_on = ['id_data_contributor_short', 'data_contributor_desc'], how='left')
		events_fct_df.drop(columns=['id_data_contributor_short', 'data_contributor_desc'], inplace=True)

		events_fct_df = events_fct_df.merge(df_dim_calendar_db[['date_id', 'full_date']], left_on = 'updated_event_date', right_on = 'full_date', how='left')
		events_fct_df.drop(columns=['full_date', 'updated_event_date'], inplace=True)
		events_fct_df.rename(columns={'date_id':'updated_date_id'}, inplace=True)

		events_fct_df = events_fct_df.merge(df_dim_calendar_db[['date_id', 'full_date']], left_on = 'occured_date', right_on = 'full_date', how='left')
		events_fct_df.drop(columns=['full_date', 'occured_date'], inplace=True)
		events_fct_df.rename(columns={'date_id':'occured_date_id'}, inplace=True)

		events_fct_df = events_fct_df.merge(df_dim_scale_db, left_on = ['magtype',	'magtype_fullname',	'description'], right_on = ['magtype',	'magtype_fullname',	'description'], how='left')
		events_fct_df.drop(columns=['magtype',	'magtype_fullname',	'description'], inplace=True)

		events_fct_df = events_fct_df.merge(df_dim_location_db, left_on = ['location', 'region'], right_on = ['location', 'region'], how='left')
		events_fct_df.drop(columns=['location', 'region'], inplace=True)

		return events_fct_df



	def upsert_events_fct(events_fct_df, engine, batch_size=5000):

		sql = """
			INSERT INTO public.events_fct (
				id,
				longitude,
				latitude,
				depth_km,
				magnitude,
				status,
				tsunami,
				significance_adj,
				updated,
				updated_date_id,
				occured_date_id,
				contributor_id,
				scale_id,
				loc_id
			)
			VALUES (
				%(id)s,
				%(longitude)s,
				%(latitude)s,
				%(depth_km)s,
				%(magnitude)s,
				%(status)s,
				%(tsunami)s,
				%(significance_adj)s,
				%(updated)s,
				%(updated_date_id)s,
				%(occured_date_id)s,
				%(contributor_id)s,
				%(scale_id)s,
				%(loc_id)s
			)
			ON CONFLICT (id) DO UPDATE SET
				magnitude = EXCLUDED.magnitude,
				depth_km = EXCLUDED.depth_km,
				updated = EXCLUDED.updated,
				scale_id = EXCLUDED.scale_id,
				longitude = EXCLUDED.longitude,
				latitude = EXCLUDED.latitude,
				status = EXCLUDED.status,
				tsunami = EXCLUDED.tsunami,
				significance_adj = EXCLUDED.significance_adj
		"""
		
		records = events_fct_df.to_dict(orient="records")
		
		conn = engine.raw_connection()
		try:
			with conn.cursor() as cur:
				execute_batch(
					cur,
					sql,
					records,
					page_size=batch_size
				)
			conn.commit()
		finally:
			conn.close()
		
		print(f"events_fct upsert completed successfully! ({len(records)} rows)")

	   
	events_df, metadata_df = get_data(last_updated_usgs)
	events_data = preprocess_data(events_df)

	# Create dataframes for the dimension tables
	contributors_dim_df = contributor_dim(events_data)
	scale_dim_df = scale_dim(events_data)
	location_dim_df = location_dim(events_data)

	# --- Map table names to dataframes ---
	#export_destinations = {
		#'contributor_dim': contributors_dim_df,
		#'scale_dim': scale_dim_df,
		#'location_dim': location_dim_df
	#}

	# --- Load and read back updated tables with IDs ---

	df_dim_contributors_db = load_dim_contributors_data(engine, contributors_dim_df, 'contributor_dim')
	df_dim_calendar_db = get_dim_calendar_data(engine, 'calendar_dim')
	df_dim_scale_db = load_dim_scale_data(engine, scale_dim_df, 'scale_dim')
	df_dim_location_db = load_dim_location_data(engine, location_dim_df, 'location_dim')

	# Create the events_fct_df with the updated dataframes from the dimension tables
	events_fct_df = events_fct(events_data)

	# Upsert fact table
	upsert_events_fct(events_fct_df, engine)
	
	return 