from fetch import process_record, expand_zip
import traceback



# using linkset text format
try: 
    ls = process_record('10.7488/era/7536')
    ls = expand_zip(ls)
    if ls:
        print('edinburough ok',ls[0])
except Exception as e:
    print(traceback.format_exc())

# using json
try:
    ls = process_record('10.5281/zenodo.891158')
    ls = expand_zip(ls)
    if ls:
        print('zenodo ok',ls[0])
except Exception as e:
    print(traceback.format_exc())

# osf.io exception through js injection
try:
    ls = process_record('10.17605/OSF.IO/A69R5')
    ls = expand_zip(ls)
    if ls:
        print('osf ok',ls[0])
except Exception as e:
    print(traceback.format_exc())

# blocking bots (dryad) not acceptable
try:
    process_record('10.6071/M3MX1B')
    print('unexpected dryad not failed')  
except Exception as e:
    print('dryad ok (not)')

# forbidden
try: 
    process_record('10.1111/wre.12255')
    print('unexpected wiley not failed')  
except Exception as e:
    print('wiley ok (not)')

# no signposting
try:
    if not process_record('10.24154/jhs.v20i2.3608'):
        print('horticulture ok (not)')
except Exception as e:
    print(traceback.format_exc())

# timeout
try:
    lk = process_record('10.57880/rdspace-ubt-52')
    print('unexpected not existing not ok (not)',lk)    
except Exception as e:
    print('not existing ok (not)')

# service not known
try:
    lk = process_record('10.3724/sp.j.1227.2012.00420')
    print('unexpected; unknown should fail',lk)
except Exception as e:
    print('unknown ok')

