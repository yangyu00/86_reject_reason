import re


def de_phone(text):
    try:
        number_list = '零〇Oo一壹幺二贰两三叁四肆五伍六陆七柒八捌九玖0-9'
        number_pattern = r'(.){6}([%s]+[^%s]{0,5}){3,11}' % (number_list, number_list)

        def phone_replacer(match):
            number_set = match.group()

            middle_result = re.sub(r'[%s](?![个十百千gG块元下])' % number_list, '*', number_set)
            if middle_result.count('***') < 1:
                return number_set

            if middle_result.count('***') == 1 and "号" not in number_set:
                return number_set

            return middle_result

        return re.sub(number_pattern, phone_replacer, text)
    except TypeError as e:
        return ""
    except Exception as e:
        print(e)


if __name__ == '__main__':
    ...
