# list possible pre-war spellings of a typed phrase, for a heads-up only. It never changes a search.
# table generated from OpenCC 1.4.2's t2jp conversion (Apache License 2.0), reversed, plus the variants 靑 and 敎.
import itertools

# each group is one modern character followed by its old form(s)
TABLE = """
乗乘 乱亂 亘亙 亜亞 仏佛 来來 侠俠 倶俱 併倂 値值 仮假 伝傳 偽僞 価價 倹儉 児兒
兎兔 内內 両兩 氷冰 凜凛 刹剎 剰剩 剣劍 剤劑 労勞 勲勳 励勵 勧勸 匀勻 区區 巻卷
却卻 即卽 参參 呉吳 呪咒 唖啞 単單 嘘噓 噛嚙 厳嚴 嘱囑 圏圈 国國 囲圍 円圓 図圖
団團 尭堯 塡填 増增 堕墮 圧壓 塁壘 壊壞 壌壤 壮壯 壱壹 寿壽 奥奧 奨奬獎 粧妝 姉姊
姫姬 嬢孃 学學 寝寢 実實 写寫 寛寬 宝寶 将將 専專 対對 届屆 属屬 峰峯 峡峽 岳嶽
巌巖 巣巢 帯帶 厠廁 廃廢 広廣 庁廳 弾彈 弥彌 弯彎 彦彥 径徑 従從 徴徵 徳德 恒恆
悦悅 恵惠 悪惡 悩惱 慎愼 惨慘 応應 懐懷 恋戀 戦戰 戯戲 戸戶 戻戾 払拂 抜拔 拝拜
挟挾 挿插 掲揭 掻搔 揺搖 捜搜 掴摑 択擇 撃擊 担擔 拠據 挙擧舉 拡擴 摂攝 撹攪 収收
効效 叙敍敘 勅敕 数數 断斷 晃晄 晋晉 晩晚 昼晝 曁暨 暦曆 暁曉 曽曾 会會 桝枡 査查
条條 桟棧 稜棱 楡榆 栄榮 槙槇 概槪 楽樂 楼樓 枢樞 様樣 横橫 桧檜 検檢 桜櫻 権權
欧歐 歓歡 歩步 歳歲 歴歷 帰歸 残殘 殻殼 殴毆 毎每 気氣 汚污 没沒 渉涉 涙淚 浄淨
浅淺 渇渴 渓溪 温溫 湿溼濕 滞滯 満滿 溌潑 潜潛 渋澀澁 沢澤 済濟 涛濤 浜濱 沪濾 滝瀧
瀬瀨 湾灣 焔焰 灯燈 焼燒 営營 炉爐 争爭 為爲 床牀 犠犧 状狀 狭狹 独獨 猟獵 獣獸
献獻 弁瓣辨辯 瓶甁 産產 画畫 当當 畳疊 痺痹 痩瘦 痴癡 発發 皐皋 盗盜 尽盡 真眞 研硏
砕碎 砺礪 秘祕 禄祿 御禦 禅禪 礼禮 祢禰 祷禱 税稅 称稱 稲稻 頴穎 穂穗 穏穩 穣穰
竃竈 窃竊 並竝 粋粹 粽糉 絶絕 糸絲 経經 緑綠 緒緖 縁緣 県縣 縦縱 総總 繍繡 縄繩
絵繪 繋繫 継繼 続續 才纔 繊纖 欠缺 缶罐 群羣 連聯 聡聰 声聲 聴聽 粛肅 唇脣 脱脫
脳腦 脚腳 胆膽 臓臟 台臺 与與 旧舊 舎舍 艶艷 茘荔 荘莊 茎莖 煙菸 莱萊 萌萠 万萬
蒋蔣 葱蔥 薫薰 蔵藏 芸藝 薬藥 芦蘆 処處 虚虛 号號 蛍螢 蝉蟬 虫蟲 蝋蠟 蚕蠶 蛮蠻
衛衞 装裝 褒襃 覚覺 覧覽 観觀 触觸 説說 謡謠 証證 訳譯 誉譽 読讀 変變 譲讓 豊豐
予豫 猫貓 弐貳 売賣 頼賴 賛贊 贋贗 践踐 軽輕 輌輛 転轉 辞辭 遥遙 逓遞 遅遲 辺邊
郎郞 郷鄉鄕 隣鄰 酔醉 医醫 醤醬 醗醱 醸釀 釈釋 鋭銳 舗鋪 録錄 銭錢 錬鍊 鎮鎭 鉄鐵
鋳鑄 鉱鑛 閲閱 関關 陥陷 随隨 険險 隠隱 双雙 雑雜 鶏雞鷄 覇霸 霊靈 静靜 顔顏 顕顯
翻飜 余餘 餅餠 騒騷 駆驅 験驗 駅驛 髄髓 体體 髪髮 闘鬥鬭 鼈鱉 鴎鷗 鹸鹼 塩鹽 麦麥
麺麪麵 麹麴 黄黃 黒黑 黙默 点點 党黨 斉齊 斎齋 歯齒 齢齡 竜龍 亀龜 青靑 教敎
"""

# manually added from official government tables from 1946-1949 spelling reform, or other seen print variants
EXTRA = "園薗 駆駈 島嶋 杯盃 富冨 野埜 涼凉 屏屛 并幷 告吿"
OLD_FORMS = {}
for group in (TABLE + " " + EXTRA).split():
    OLD_FORMS[group[0]] = OLD_FORMS.get(group[0], "") + group[1:] # note that some modern characters have multiple traditional forms

# every way of swapping characters in text for old forms, excluding text itself
# limit stops a long phrase from producing an enormous number of combinations
def oldSpellings(text, limit=200):
    choices = [char + OLD_FORMS.get(char, "") for char in text]
    all_old = "".join(c[-1] for c in choices) # make sure even if we hit limit of >7 kanji conversions, at least one all traditional output
    spellings = [all_old] if all_old != text else []
    spellings = []
    for combo in itertools.product(*choices): # cartesian product over iterable strings
        spelling = "".join(combo) # join the product of characters back into a string
        if spelling != text: # skip the product resulting in the original string
            spellings.append(spelling)
            if len(spellings) >= limit: # 2^k kanji combinations < limit allowed
                break
    return spellings
