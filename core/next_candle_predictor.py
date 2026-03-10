
def predict_next_candle(df):

    last=df.iloc[-1]
    prev=df.iloc[-2]

    direction="neutral"

    if last["close"]>last["open"]:
        direction="bull"

    if last["close"]<last["open"]:
        direction="bear"

    # simple momentum heuristic
    momentum=last["close"]-prev["close"]

    if momentum>0:
        next_pred="CALL"
    elif momentum<0:
        next_pred="PUT"
    else:
        next_pred="NO TRADE"

    return {
        "current_candle":direction,
        "momentum":float(momentum),
        "next_prediction":next_pred
    }
